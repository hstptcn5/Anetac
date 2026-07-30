package engine

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hstptcn5/Anetac/internal/clock"
	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/delivery/httpdelivery"
	"github.com/hstptcn5/Anetac/internal/model"
	"github.com/hstptcn5/Anetac/internal/observability"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

type midpointRandom struct{}

func (midpointRandom) Int64N(n int64) int64 { return n / 2 }

func engineConfig(path, url string, maxAttempts, workers int) config.Config {
	return config.Config{
		Version: 1,
		Database: config.Database{
			Path: path, BusyTimeout: config.Duration{Duration: time.Second},
			PollInterval: config.Duration{Duration: 10 * time.Millisecond},
			Workers:      workers, BatchSize: workers,
			LeaseDuration:   config.Duration{Duration: 200 * time.Millisecond},
			MaxPayloadBytes: 1 << 20,
		},
		Server:  config.Server{Listen: "127.0.0.1:0", ShutdownTimeout: config.Duration{Duration: time.Second}},
		Logging: config.Logging{Level: "error", Format: "text"},
		Destinations: map[string]config.Destination{"demo": {
			URL: url, Timeout: config.Duration{Duration: 50 * time.Millisecond},
			Retry: config.Retry{
				MaxAttempts: maxAttempts, BaseDelay: config.Duration{Duration: 10 * time.Millisecond},
				MaxDelay: config.Duration{Duration: 30 * time.Millisecond}, HonorRetryAfter: true,
			},
		}},
	}
}

func setupEngine(t *testing.T, url string, maxAttempts, workers int) (*Engine, *sqlite.Store) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.db")
	store, err := sqlite.Open(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if _, err := store.Initialize(context.Background(), time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	cfg := engineConfig(path, url, maxAttempts, workers)
	metrics := observability.New(workers)
	return New(cfg, store, httpdelivery.New("test"), clock.Real{}, midpointRandom{}, metrics,
		slog.New(slog.NewTextHandler(io.Discard, nil)), "test-instance"), store
}

func insert(t *testing.T, store *sqlite.Store, id string) {
	t.Helper()
	_, err := store.DB().Exec(`
		INSERT INTO anetac_outbox(id,topic,destination,payload) VALUES(?,?,?,?)`,
		id, "order.created", "demo", `{"id":"`+id+`"}`)
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func stopEngine(t *testing.T, engine *Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := engine.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineThenOnline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	eng, store := setupEngine(t, "http://"+addr+"/events", 20, 2)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer stopEngine(t, eng)
	insert(t, store, "offline")
	eventually(t, 2*time.Second, func() bool {
		event, _ := store.Get(context.Background(), "offline")
		return event.Attempts >= 1
	})
	listener, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})}
	go server.Serve(listener)
	defer server.Shutdown(context.Background())
	eventually(t, 3*time.Second, func() bool {
		event, _ := store.Get(context.Background(), "offline")
		return event.Status == model.StatusDelivered
	})
	history, _ := store.History(context.Background(), "offline")
	if len(history) < 2 {
		t.Fatalf("expected retry history, got %d attempts", len(history))
	}
}

func TestTemporaryFailureThenSuccessAndPermanentFailure(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) <= 2 {
			http.Error(w, "temporary", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	eng, store := setupEngine(t, server.URL, 5, 2)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	insert(t, store, "event")
	eventually(t, 2*time.Second, func() bool {
		event, _ := store.Get(context.Background(), "event")
		return event.Status == model.StatusDelivered
	})
	stopEngine(t, eng)
	event, _ := store.Get(context.Background(), "event")
	if event.Attempts != 3 {
		t.Fatalf("attempts=%d", event.Attempts)
	}
	history, _ := store.History(context.Background(), "event")
	if len(history) != 3 {
		t.Fatalf("history=%d", len(history))
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer bad.Close()
	eng2, store2 := setupEngine(t, bad.URL, 5, 1)
	if err := eng2.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer stopEngine(t, eng2)
	insert(t, store2, "dead")
	eventually(t, time.Second, func() bool {
		event, _ := store2.Get(context.Background(), "dead")
		return event.Status == model.StatusDead
	})
	dead, _ := store2.Get(context.Background(), "dead")
	if dead.Attempts != 1 {
		t.Fatalf("permanent 400 attempted %d times", dead.Attempts)
	}
}

func TestAttemptsExhaustedConcurrentEventsAndStop(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "temporary", http.StatusInternalServerError)
	}))
	defer server.Close()
	eng, store := setupEngine(t, server.URL, 2, 4)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		insert(t, store, "event-"+time.Unix(0, int64(i)).Format("150405.000000000"))
	}
	eventually(t, 15*time.Second, func() bool {
		counts, _ := store.Counts(context.Background(), time.Now())
		return counts.Dead == 100
	})
	list, _ := store.List(context.Background(), model.Filter{Status: model.StatusDead, Limit: 200})
	for _, event := range list {
		if event.Attempts != 2 || event.LastErrorCode == nil || *event.LastErrorCode != "attempts_exhausted" {
			t.Fatalf("bad exhausted event: %+v", event)
		}
	}
	stopEngine(t, eng)
	stopEngine(t, eng)
}

func TestExpiredClaimIsRecovered(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	eng, store := setupEngine(t, server.URL, 3, 1)
	insert(t, store, "crashed")
	claim, err := store.Claim(context.Background(), time.Now(), 1, 20*time.Millisecond, "crashed-instance")
	if err != nil || len(claim.Events) != 1 {
		t.Fatalf("initial claim: %+v %v", claim, err)
	}
	time.Sleep(25 * time.Millisecond)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer stopEngine(t, eng)
	eventually(t, time.Second, func() bool {
		event, _ := store.Get(context.Background(), "crashed")
		return event.Status == model.StatusDelivered
	})
}

type failOnceStore struct {
	*sqlite.Store
	failed atomic.Bool
}

func (s *failOnceStore) Finalize(ctx context.Context, result model.Finalize) error {
	if s.failed.CompareAndSwap(false, true) {
		return context.DeadlineExceeded
	}
	return s.Store.Finalize(ctx, result)
}

func TestReceiverAcceptedBeforeFinalizeFailureUsesSameDeliveryID(t *testing.T) {
	var mu sync.Mutex
	var deliveryIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		deliveryIDs = append(deliveryIDs, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "ambiguous.db")
	store, err := sqlite.Open(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Initialize(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	cfg := engineConfig(path, server.URL, 3, 1)
	cfg.Database.LeaseDuration = config.Duration{Duration: 40 * time.Millisecond}
	wrapped := &failOnceStore{Store: store}
	eng := New(cfg, wrapped, httpdelivery.New("test"), clock.Real{}, midpointRandom{},
		observability.New(1), slog.New(slog.NewTextHandler(io.Discard, nil)), "ambiguous")
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer stopEngine(t, eng)
	insert(t, store, "ambiguous")
	eventually(t, time.Second, func() bool {
		event, _ := store.Get(context.Background(), "ambiguous")
		return event.Status == model.StatusDelivered
	})
	mu.Lock()
	defer mu.Unlock()
	if len(deliveryIDs) < 2 || deliveryIDs[0] != "ambiguous:0" || deliveryIDs[0] != deliveryIDs[1] {
		t.Fatalf("crash-ambiguity IDs: %v", deliveryIDs)
	}
}
