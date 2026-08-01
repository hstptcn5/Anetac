package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hstptcn5/Anetac/internal/model"
	_ "modernc.org/sqlite"
)

const CurrentSchemaVersion = 2

var (
	ErrLeaseLost    = errors.New("lease ownership lost")
	ErrNotFound     = errors.New("event not found")
	ErrInvalidState = errors.New("event state does not permit operation")
)

//go:embed migrations/001_initial.sql
var initialMigration string

//go:embed migrations/002_correlation.sql
var correlationMigration string

type Store struct {
	db *sql.DB
}

func Open(path string, busyTimeout time.Duration) (*Store, error) {
	if path == "" {
		return nil, errors.New("database path must not be empty")
	}
	ms := max(busyTimeout.Milliseconds(), 1)
	dsn := fmt.Sprintf("file:%s?_pragma=foreign_keys(1)&_pragma=busy_timeout(%d)", path, ms)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error                   { return s.db.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }
func (s *Store) DB() *sql.DB                    { return s.db }

func (s *Store) Initialize(ctx context.Context, now time.Time) (int, error) {
	if _, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS anetac_schema_migrations (
		version INTEGER PRIMARY KEY, applied_at_ms INTEGER NOT NULL
	)`); err != nil {
		return 0, fmt.Errorf("create migration table: %w", err)
	}
	version, err := s.SchemaVersion(ctx)
	if err != nil {
		return 0, err
	}
	if version > CurrentSchemaVersion {
		return version, fmt.Errorf("database schema version %d is newer than supported version %d", version, CurrentSchemaVersion)
	}
	if version < 1 {
		if err := s.applyMigration(ctx, 1, initialMigration, now); err != nil {
			return version, err
		}
		version = 1
	}
	if version < 2 {
		if err := s.applyMigration(ctx, 2, correlationMigration, now); err != nil {
			return version, err
		}
		version = 2
	}
	return version, nil
}

func (s *Store) applyMigration(ctx context.Context, version int, migration string, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration %d: %w", version, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, migration); err != nil {
		return fmt.Errorf("apply migration %d: %w", version, err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO anetac_schema_migrations(version, applied_at_ms) VALUES(?, ?)`,
		version, now.UTC().UnixMilli()); err != nil {
		return fmt.Errorf("record migration %d: %w", version, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %d: %w", version, err)
	}
	return nil
}

func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	var version int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM anetac_schema_migrations`).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("read schema version: %w", err)
	}
	return version, nil
}

func (s *Store) ValidateSchema(ctx context.Context) error {
	version, err := s.SchemaVersion(ctx)
	if err != nil {
		return err
	}
	if version != CurrentSchemaVersion {
		return fmt.Errorf("schema version is %d, expected %d", version, CurrentSchemaVersion)
	}
	required := []string{
		"anetac_outbox", "anetac_delivery_attempts",
		"idx_anetac_outbox_dispatch", "idx_anetac_outbox_lease",
		"idx_anetac_outbox_destination", "idx_anetac_attempts_event", "idx_anetac_attempts_finished",
		"idx_anetac_outbox_command", "idx_anetac_outbox_correlation",
	}
	for _, name := range required {
		var found string
		err := s.db.QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE name = ? AND type IN ('table','index')`, name).Scan(&found)
		if err != nil {
			return fmt.Errorf("required database object %s is missing", name)
		}
	}
	var foreignKeys int
	if err := s.db.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil || foreignKeys != 1 {
		return errors.New("SQLite foreign keys are not enabled")
	}
	return nil
}

type ClaimResult struct {
	Events    []model.Event
	Recovered int
}

func (s *Store) Claim(ctx context.Context, now time.Time, limit int, lease time.Duration, owner string) (ClaimResult, error) {
	if limit <= 0 {
		return ClaimResult{}, nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("acquire claim connection: %w", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return ClaimResult{}, fmt.Errorf("begin immediate claim: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()
	nowMS := now.UTC().UnixMilli()
	rows, err := conn.QueryContext(ctx, `
		SELECT id, status FROM anetac_outbox
		WHERE (status = 'pending' AND available_at_ms <= ?)
		   OR (status = 'processing' AND lease_until_ms < ?)
		ORDER BY available_at_ms, created_at_ms, id
		LIMIT ?`, nowMS, nowMS, limit)
	if err != nil {
		return ClaimResult{}, fmt.Errorf("select claim candidates: %w", err)
	}
	type candidate struct{ id, status string }
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.status); err != nil {
			rows.Close()
			return ClaimResult{}, fmt.Errorf("scan claim candidate: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Close(); err != nil {
		return ClaimResult{}, fmt.Errorf("close claim candidates: %w", err)
	}
	recovered := 0
	claimedIDs := make([]string, 0, len(candidates))
	for _, c := range candidates {
		result, err := conn.ExecContext(ctx, `
			UPDATE anetac_outbox
			SET status='processing', lease_owner=?, lease_until_ms=?, updated_at_ms=?
			WHERE id=? AND (
				(status='pending' AND available_at_ms <= ?)
				OR (status='processing' AND lease_until_ms < ?)
			)`, owner, now.Add(lease).UnixMilli(), nowMS, c.id, nowMS, nowMS)
		if err != nil {
			return ClaimResult{}, fmt.Errorf("claim event %s: %w", c.id, err)
		}
		affected, _ := result.RowsAffected()
		if affected == 1 {
			claimedIDs = append(claimedIDs, c.id)
			if c.status == model.StatusProcessing {
				recovered++
			}
		}
	}
	var events []model.Event
	if len(claimedIDs) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(claimedIDs)), ",")
		args := make([]any, 0, len(claimedIDs)+1)
		args = append(args, owner)
		for _, id := range claimedIDs {
			args = append(args, id)
		}
		events, err = queryEvents(ctx, conn, `
			SELECT `+eventColumns+` FROM anetac_outbox
			WHERE status='processing' AND lease_owner=? AND id IN (`+placeholders+`)
			ORDER BY available_at_ms, created_at_ms, id`, args...)
		if err != nil {
			return ClaimResult{}, err
		}
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return ClaimResult{}, fmt.Errorf("commit claim: %w", err)
	}
	committed = true
	return ClaimResult{Events: events, Recovered: recovered}, nil
}

func (s *Store) Finalize(ctx context.Context, f model.Finalize) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin finalize: %w", err)
	}
	defer tx.Rollback()
	var currentAttempts int
	err = tx.QueryRowContext(ctx, `
		SELECT attempts FROM anetac_outbox
		WHERE id=? AND status='processing' AND lease_owner=? AND generation=?`,
		f.EventID, f.LeaseOwner, f.Generation).Scan(&currentAttempts)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("verify lease ownership: %w", err)
	}
	if f.Attempt != currentAttempts+1 {
		return fmt.Errorf("attempt number %d does not follow stored attempts %d", f.Attempt, currentAttempts)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO anetac_delivery_attempts(
			event_id,generation,attempt,destination,started_at_ms,finished_at_ms,duration_ms,
			outcome,http_status,error_code,error_message
		) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		f.EventID, f.Generation, f.Attempt, f.Destination, f.StartedAtMS, f.FinishedAtMS,
		max(f.FinishedAtMS-f.StartedAtMS, 0), f.Outcome, f.HTTPStatus, f.ErrorCode, truncate(f.ErrorMessage, 1024)); err != nil {
		return fmt.Errorf("insert delivery history: %w", err)
	}
	status := model.StatusDead
	var deliveredAt any
	availableAt := f.NextAvailable
	switch f.Outcome {
	case "delivered":
		status, deliveredAt = model.StatusDelivered, f.FinishedAtMS
	case "retry_scheduled", "transport_error":
		if f.NextAvailable > 0 {
			status = model.StatusPending
		}
	case "cancelled":
		return errors.New("cancelled attempts must retain their lease for expiry recovery")
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE anetac_outbox SET
			status=?, attempts=attempts+1, available_at_ms=CASE WHEN ? > 0 THEN ? ELSE available_at_ms END,
			lease_owner=NULL, lease_until_ms=NULL, delivered_at_ms=?,
			last_http_status=?, last_error_code=?, last_error=?, updated_at_ms=?
		WHERE id=? AND status='processing' AND lease_owner=? AND generation=?`,
		status, availableAt, availableAt, deliveredAt, f.HTTPStatus, f.ErrorCode,
		truncate(f.ErrorMessage, 1024), f.FinishedAtMS, f.EventID, f.LeaseOwner, f.Generation)
	if err != nil {
		return fmt.Errorf("update finalized event: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		return ErrLeaseLost
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit finalize: %w", err)
	}
	return nil
}

func (s *Store) Get(ctx context.Context, id string) (model.Event, error) {
	events, err := queryEvents(ctx, s.db, `SELECT `+eventColumns+` FROM anetac_outbox WHERE id=?`, id)
	if err != nil {
		return model.Event{}, err
	}
	if len(events) == 0 {
		return model.Event{}, ErrNotFound
	}
	return events[0], nil
}

func (s *Store) History(ctx context.Context, id string) ([]model.Attempt, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id,event_id,generation,attempt,destination,started_at_ms,finished_at_ms,duration_ms,
		       outcome,http_status,error_code,error_message
		FROM anetac_delivery_attempts WHERE event_id=?
		ORDER BY generation,attempt`, id)
	if err != nil {
		return nil, fmt.Errorf("query history: %w", err)
	}
	defer rows.Close()
	var attempts []model.Attempt
	for rows.Next() {
		var a model.Attempt
		if err := rows.Scan(&a.ID, &a.EventID, &a.Generation, &a.Attempt, &a.Destination,
			&a.StartedAtMS, &a.FinishedAtMS, &a.DurationMS, &a.Outcome, &a.HTTPStatus,
			&a.ErrorCode, &a.ErrorMessage); err != nil {
			return nil, fmt.Errorf("scan history: %w", err)
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}

func (s *Store) List(ctx context.Context, filter model.Filter) ([]model.Event, error) {
	if filter.Limit <= 0 || filter.Limit > 1000 {
		filter.Limit = 50
	}
	query := `SELECT ` + eventColumns + ` FROM anetac_outbox WHERE 1=1`
	var args []any
	for _, item := range []struct {
		clause, value string
	}{{" AND status=?", filter.Status}, {" AND destination=?", filter.Destination}, {" AND topic=?", filter.Topic}} {
		if item.value != "" {
			query += item.clause
			args = append(args, item.value)
		}
	}
	query += " ORDER BY created_at_ms DESC,id DESC LIMIT ?"
	args = append(args, filter.Limit)
	return queryEvents(ctx, s.db, query, args...)
}

func (s *Store) Replay(ctx context.Context, id string, now time.Time) (model.Event, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE anetac_outbox SET generation=generation+1, attempts=0, status='pending',
			available_at_ms=?, lease_owner=NULL, lease_until_ms=NULL, delivered_at_ms=NULL,
			last_http_status=NULL,last_error_code=NULL,last_error=NULL,updated_at_ms=?
		WHERE id=? AND status IN ('dead','delivered')`, now.UnixMilli(), now.UnixMilli(), id)
	if err != nil {
		return model.Event{}, fmt.Errorf("replay event: %w", err)
	}
	affected, _ := result.RowsAffected()
	if affected != 1 {
		if _, getErr := s.Get(ctx, id); errors.Is(getErr, ErrNotFound) {
			return model.Event{}, ErrNotFound
		}
		return model.Event{}, ErrInvalidState
	}
	return s.Get(ctx, id)
}

func (s *Store) Purge(ctx context.Context, status string, before time.Time, execute bool) (int64, error) {
	if status != model.StatusDelivered && status != model.StatusDead {
		return 0, errors.New("purge status must be delivered or dead")
	}
	var count int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM anetac_outbox WHERE status=? AND updated_at_ms<?`,
		status, before.UnixMilli()).Scan(&count); err != nil {
		return 0, fmt.Errorf("count purge candidates: %w", err)
	}
	if !execute || count == 0 {
		return count, nil
	}
	result, err := s.db.ExecContext(ctx,
		`DELETE FROM anetac_outbox WHERE status=? AND updated_at_ms<?`, status, before.UnixMilli())
	if err != nil {
		return 0, fmt.Errorf("purge events: %w", err)
	}
	return result.RowsAffected()
}

func (s *Store) Counts(ctx context.Context, now time.Time) (model.Counts, error) {
	var c model.Counts
	var oldest sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status='processing' THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status='delivered' THEN 1 ELSE 0 END),0),
			COALESCE(SUM(CASE WHEN status='dead' THEN 1 ELSE 0 END),0),
			MIN(CASE WHEN status='pending' THEN created_at_ms END)
		FROM anetac_outbox`).Scan(&c.Pending, &c.Processing, &c.Delivered, &c.Dead, &oldest)
	if err != nil {
		return c, fmt.Errorf("count outbox states: %w", err)
	}
	if oldest.Valid {
		c.OldestPendingAgeSeconds = max(float64(now.UnixMilli()-oldest.Int64)/1000, 0)
	}
	return c, nil
}

const eventColumns = `id,topic,destination,payload,status,generation,attempts,created_at_ms,
	available_at_ms,lease_owner,lease_until_ms,delivered_at_ms,last_http_status,last_error_code,
	last_error,command_id,correlation_id,causation_id,updated_at_ms`

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func queryEvents(ctx context.Context, q queryer, query string, args ...any) ([]model.Event, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query events: %w", err)
	}
	defer rows.Close()
	var events []model.Event
	for rows.Next() {
		var e model.Event
		var payload string
		var commandID, correlationID, causationID sql.NullString
		if err := rows.Scan(&e.ID, &e.Topic, &e.Destination, &payload, &e.Status, &e.Generation,
			&e.Attempts, &e.CreatedAtMS, &e.AvailableAtMS, &e.LeaseOwner, &e.LeaseUntilMS,
			&e.DeliveredAtMS, &e.LastHTTPStatus, &e.LastErrorCode, &e.LastError, &commandID,
			&correlationID, &causationID, &e.UpdatedAtMS); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		e.Payload = []byte(payload)
		e.CommandID = commandID.String
		e.CorrelationID = correlationID.String
		e.CausationID = causationID.String
		events = append(events, e)
	}
	return events, rows.Err()
}

func truncate(value *string, limit int) any {
	if value == nil {
		return nil
	}
	clean := strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' || r >= 32 {
			return r
		}
		return -1
	}, *value)
	if len(clean) > limit {
		clean = clean[:limit]
	}
	return clean
}
