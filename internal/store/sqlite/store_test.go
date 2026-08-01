package sqlite

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hstptcn5/Anetac/internal/model"
)

func testStore(t *testing.T) (*Store, time.Time) {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "test.db"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	now := time.Date(2026, 7, 30, 5, 0, 0, 0, time.UTC)
	if _, err := store.Initialize(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	return store, now
}

func insertEvent(t *testing.T, store *Store, id string, created, available int64) {
	t.Helper()
	_, err := store.DB().Exec(`
		INSERT INTO anetac_outbox(id,topic,destination,payload,created_at_ms,available_at_ms,updated_at_ms)
		VALUES(?,?,?,?,?,?,?)`, id, "order.created", "demo", `{"id":"`+id+`"}`,
		created, available, created)
	if err != nil {
		t.Fatal(err)
	}
}

func TestMigrationIsIdempotentAndRejectsNewerSchema(t *testing.T) {
	store, now := testStore(t)
	if version, err := store.Initialize(context.Background(), now); err != nil || version != CurrentSchemaVersion {
		t.Fatalf("idempotent migration: version=%d err=%v", version, err)
	}
	if err := store.ValidateSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(`INSERT INTO anetac_schema_migrations(version,applied_at_ms) VALUES(3,?)`, now.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Initialize(context.Background(), now); err == nil {
		t.Fatal("newer schema was accepted")
	}
}

func TestMigrationUpgradesVersionOneWithoutLosingEvents(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "v1.db"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Date(2026, 7, 30, 5, 0, 0, 0, time.UTC)
	if _, err := store.DB().Exec(initialMigration); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().Exec(
		`INSERT INTO anetac_schema_migrations(version,applied_at_ms) VALUES(1,?)`, now.UnixMilli(),
	); err != nil {
		t.Fatal(err)
	}
	insertEvent(t, store, "existing", now.UnixMilli(), now.UnixMilli())
	version, err := store.Initialize(context.Background(), now.Add(time.Second))
	if err != nil || version != CurrentSchemaVersion {
		t.Fatalf("upgrade: version=%d err=%v", version, err)
	}
	event, err := store.Get(context.Background(), "existing")
	if err != nil || event.ID != "existing" || event.CommandID != "" {
		t.Fatalf("upgraded event: %+v err=%v", event, err)
	}
}

func TestCorrelationMetadataSurvivesClaimAndReplay(t *testing.T) {
	store, now := testStore(t)
	_, err := store.DB().Exec(`
		INSERT INTO anetac_outbox(
			id,topic,destination,payload,created_at_ms,available_at_ms,updated_at_ms,
			command_id,correlation_id,causation_id
		) VALUES(?,?,?,?,?,?,?,?,?,?)`,
		"correlated", "sale.completed", "accounting", `{}`, now.UnixMilli(), now.UnixMilli(),
		now.UnixMilli(), "cmd_1", "checkout_1", "cmd_1",
	)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := store.Claim(context.Background(), now, 1, time.Minute, "owner")
	if err != nil {
		t.Fatal(err)
	}
	event := claim.Events[0]
	if event.CommandID != "cmd_1" || event.CorrelationID != "checkout_1" || event.CausationID != "cmd_1" {
		t.Fatalf("claim lost correlation metadata: %+v", event)
	}
	status := 400
	code := "http_4xx"
	if err := store.Finalize(context.Background(), model.Finalize{
		EventID: event.ID, LeaseOwner: "owner", Generation: 0, Attempt: 1,
		Destination: event.Destination, StartedAtMS: now.UnixMilli(),
		FinishedAtMS: now.Add(time.Second).UnixMilli(), Outcome: "permanent_failure",
		HTTPStatus: &status, ErrorCode: &code,
	}); err != nil {
		t.Fatal(err)
	}
	replayed, err := store.Replay(context.Background(), event.ID, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if replayed.CommandID != "cmd_1" || replayed.CorrelationID != "checkout_1" || replayed.CausationID != "cmd_1" {
		t.Fatalf("replay lost correlation metadata: %+v", replayed)
	}
}

func TestClaimOrderingLeaseAndRecovery(t *testing.T) {
	store, now := testStore(t)
	insertEvent(t, store, "evt_b", now.UnixMilli(), now.UnixMilli())
	insertEvent(t, store, "evt_a", now.Add(-time.Second).UnixMilli(), now.UnixMilli())
	insertEvent(t, store, "future", now.UnixMilli(), now.Add(time.Hour).UnixMilli())
	claim, err := store.Claim(context.Background(), now, 1, time.Second, "owner-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(claim.Events) != 1 || claim.Events[0].ID != "evt_a" ||
		claim.Events[0].LeaseOwner == nil || *claim.Events[0].LeaseOwner != "owner-1" {
		t.Fatalf("unexpected first claim: %+v", claim)
	}
	reclaimed, err := store.Claim(context.Background(), now.Add(2*time.Second), 1, time.Second, "owner-2")
	if err != nil {
		t.Fatal(err)
	}
	if reclaimed.Recovered != 1 || reclaimed.Events[0].ID != "evt_a" || reclaimed.Events[0].Attempts != 0 {
		t.Fatalf("unexpected recovery: %+v", reclaimed)
	}
}

func TestClaimDoesNotReturnAnExistingInFlightLeaseForSameOwner(t *testing.T) {
	store, now := testStore(t)
	insertEvent(t, store, "in-flight", now.UnixMilli(), now.UnixMilli())
	first, err := store.Claim(context.Background(), now, 1, time.Minute, "stable-owner")
	if err != nil || len(first.Events) != 1 {
		t.Fatalf("first claim: %+v err=%v", first, err)
	}
	second, err := store.Claim(context.Background(), now.Add(time.Millisecond), 1, time.Minute, "stable-owner")
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Events) != 0 {
		t.Fatalf("existing in-flight lease was returned as a new claim: %+v", second.Events)
	}
}

func TestFinalizeIsAtomicAndLeaseGuarded(t *testing.T) {
	store, now := testStore(t)
	insertEvent(t, store, "evt", now.UnixMilli(), now.UnixMilli())
	claim, _ := store.Claim(context.Background(), now, 1, time.Minute, "owner")
	event := claim.Events[0]
	code, message := "http_500", "temporary"
	f := model.Finalize{
		EventID: event.ID, LeaseOwner: "wrong", Generation: 0, Attempt: 1,
		Destination: "demo", StartedAtMS: now.UnixMilli(), FinishedAtMS: now.Add(time.Millisecond).UnixMilli(),
		Outcome: "retry_scheduled", ErrorCode: &code, ErrorMessage: &message,
		NextAvailable: now.Add(time.Second).UnixMilli(),
	}
	if err := store.Finalize(context.Background(), f); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("wrong owner: %v", err)
	}
	history, _ := store.History(context.Background(), event.ID)
	if len(history) != 0 {
		t.Fatal("lease-lost finalization wrote history")
	}
	f.LeaseOwner = "owner"
	if err := store.Finalize(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	updated, _ := store.Get(context.Background(), event.ID)
	if updated.Status != model.StatusPending || updated.Attempts != 1 {
		t.Fatalf("retry state: %+v", updated)
	}
	history, _ = store.History(context.Background(), event.ID)
	if len(history) != 1 || history[0].Outcome != "retry_scheduled" {
		t.Fatalf("history: %+v", history)
	}
}

func TestDeliveredReplayHistoryAndPurge(t *testing.T) {
	store, now := testStore(t)
	insertEvent(t, store, "evt", now.UnixMilli(), now.UnixMilli())
	claim, _ := store.Claim(context.Background(), now, 1, time.Minute, "owner")
	status := 204
	f := model.Finalize{
		EventID: claim.Events[0].ID, LeaseOwner: "owner", Generation: 0, Attempt: 1,
		Destination: "demo", StartedAtMS: now.UnixMilli(), FinishedAtMS: now.Add(time.Millisecond).UnixMilli(),
		Outcome: "delivered", HTTPStatus: &status,
	}
	if err := store.Finalize(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	replayed, err := store.Replay(context.Background(), "evt", now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Generation != 1 || replayed.Attempts != 0 || replayed.Status != model.StatusPending ||
		replayed.DeliveryID() != "evt:1" {
		t.Fatalf("replay: %+v", replayed)
	}
	history, _ := store.History(context.Background(), "evt")
	if len(history) != 1 {
		t.Fatal("replay deleted history")
	}
	if _, err := store.Purge(context.Background(), model.StatusPending, now, true); err == nil {
		t.Fatal("pending purge was allowed")
	}
	insertEvent(t, store, "purge-me", now.UnixMilli(), now.UnixMilli())
	purgeClaim, _ := store.Claim(context.Background(), now.Add(2*time.Second), 1, time.Minute, "purger")
	purgeFinalize := f
	purgeFinalize.EventID = purgeClaim.Events[0].ID
	purgeFinalize.LeaseOwner = "purger"
	purgeFinalize.StartedAtMS = now.Add(2 * time.Second).UnixMilli()
	purgeFinalize.FinishedAtMS = now.Add(2*time.Second + time.Millisecond).UnixMilli()
	if err := store.Finalize(context.Background(), purgeFinalize); err != nil {
		t.Fatal(err)
	}
	count, err := store.Purge(context.Background(), model.StatusDelivered, now.Add(3*time.Second), false)
	if err != nil || count != 1 {
		t.Fatalf("purge dry run: count=%d err=%v", count, err)
	}
	count, err = store.Purge(context.Background(), model.StatusDelivered, now.Add(3*time.Second), true)
	if err != nil || count != 1 {
		t.Fatalf("purge: count=%d err=%v", count, err)
	}
	if _, err := store.Get(context.Background(), "purge-me"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("purged event still exists: %v", err)
	}
}

func TestConcurrentStoresNeverDoubleClaim(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.db")
	first, err := Open(path, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := Open(path, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	now := time.Now().UTC()
	if _, err := first.Initialize(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		insertEvent(t, first, fmt.Sprintf("evt_%03d", i), now.UnixMilli(), now.UnixMilli())
	}
	var wg sync.WaitGroup
	var a, b ClaimResult
	var errA, errB error
	wg.Add(2)
	go func() {
		defer wg.Done()
		a, errA = first.Claim(context.Background(), now, 100, time.Minute, "first")
	}()
	go func() {
		defer wg.Done()
		b, errB = second.Claim(context.Background(), now, 100, time.Minute, "second")
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("claim errors: %v %v", errA, errB)
	}
	seen := make(map[string]string)
	for _, group := range []struct {
		owner  string
		events []model.Event
	}{{"first", a.Events}, {"second", b.Events}} {
		for _, event := range group.events {
			if previous := seen[event.ID]; previous != "" {
				t.Fatalf("%s claimed by %s and %s", event.ID, previous, group.owner)
			}
			seen[event.ID] = group.owner
		}
	}
	if len(seen) != 100 {
		t.Fatalf("claimed %d events", len(seen))
	}
}

func TestDatabaseBusyIsReturned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "busy.db")
	holder, err := Open(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	contender, err := Open(path, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer contender.Close()
	now := time.Now()
	if _, err := holder.Initialize(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	conn, err := holder.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(context.Background(), "ROLLBACK")
	if _, err := contender.Claim(context.Background(), now, 1, time.Second, "contender"); err == nil {
		t.Fatal("claim unexpectedly succeeded while database write lock was held")
	}
}
