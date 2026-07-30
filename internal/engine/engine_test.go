package engine

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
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

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type blockingOnceTransport struct {
	calls    atomic.Int32
	started  chan struct{}
	canceled chan struct{}
}

func newBlockingOnceTransport() *blockingOnceTransport {
	return &blockingOnceTransport{
		started:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
}

func (t *blockingOnceTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if t.calls.Add(1) == 1 {
		close(t.started)
		<-request.Context().Done()
		close(t.canceled)
		return nil, request.Context().Err()
	}
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    request,
	}, nil
}

func deliveryClient(transport http.RoundTripper) *httpdelivery.Client {
	return httpdelivery.NewWithHTTPClient("test", &http.Client{Transport: transport},
		func(string) (string, bool) { return "", false })
}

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

func insertAt(t *testing.T, store *sqlite.Store, id string, now time.Time) {
	t.Helper()
	nowMS := now.UnixMilli()
	_, err := store.DB().Exec(`
		INSERT INTO anetac_outbox(
			id,topic,destination,payload,created_at_ms,available_at_ms,updated_at_ms
		) VALUES(?,?,?,?,?,?,?)`,
		id, "order.created", "demo", `{"id":"`+id+`"}`, nowMS, nowMS, nowMS)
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
	transport := roundTripperFunc(func(request *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("temporary")),
			Request:    request,
		}, nil
	})
	eng, store := setupEngine(t, "http://delivery.invalid", 2, 16)
	store.DB().SetMaxOpenConns(1)
	if _, err := store.DB().Exec(`PRAGMA synchronous=OFF`); err != nil {
		t.Fatal(err)
	}
	eng.delivery = deliveryClient(transport)
	eng.cfg.Database.PollInterval = config.Duration{Duration: time.Millisecond}
	destination := eng.cfg.Destinations["demo"]
	destination.Retry.BaseDelay = config.Duration{Duration: time.Nanosecond}
	destination.Retry.MaxDelay = config.Duration{Duration: time.Nanosecond}
	eng.cfg.Destinations["demo"] = destination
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

func TestStopCancelsBlockedDeliveryRetainsLeaseAndRecovers(t *testing.T) {
	transport := newBlockingOnceTransport()

	path := filepath.Join(t.TempDir(), "blocked-delivery.db")
	store, err := sqlite.Open(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	start := time.Date(2026, 7, 30, 6, 0, 0, 0, time.UTC)
	if _, err := store.Initialize(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	cfg := engineConfig(path, "http://delivery.invalid", 3, 1)
	cfg.Destinations["demo"] = config.Destination{
		URL: "http://delivery.invalid", Timeout: config.Duration{Duration: 10 * time.Second},
		Retry: cfg.Destinations["demo"].Retry,
	}
	cfg.Database.LeaseDuration = config.Duration{Duration: time.Second}
	fakeClock := &clock.Fixed{Time: start}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(cfg, store, deliveryClient(transport), fakeClock, midpointRandom{},
		observability.New(1), logger, "blocked-delivery")
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = eng.Stop(ctx)
	}()
	insertAt(t, store, "blocked-delivery", start)
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("delivery did not start")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	startedStop := time.Now()
	err = eng.Stop(stopCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(startedStop); elapsed > 250*time.Millisecond {
		t.Fatalf("Stop() exceeded bounded deadline: %s", elapsed)
	}
	waitForEngineDone(t, eng, time.Second)
	select {
	case <-transport.canceled:
	case <-time.After(time.Second):
		t.Fatal("delivery context was not cancelled")
	}

	retained, err := store.Get(context.Background(), "blocked-delivery")
	if err != nil {
		t.Fatal(err)
	}
	if retained.Status != model.StatusProcessing || retained.Attempts != 0 ||
		retained.LeaseOwner == nil {
		t.Fatalf("ambiguous delivery lease was not retained: %+v", retained)
	}

	fakeClock.Advance(2 * time.Second)
	recovery := New(cfg, store, deliveryClient(transport), fakeClock, midpointRandom{},
		observability.New(1), logger, "recovery")
	if err := recovery.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, func() bool {
		event, getErr := store.Get(context.Background(), "blocked-delivery")
		return getErr == nil && event.Status == model.StatusDelivered
	})
	stopEngine(t, recovery)
	if transport.calls.Load() < 2 {
		t.Fatalf("recovery did not redeliver: calls=%d", transport.calls.Load())
	}
}

type blockingFinalizeStore struct {
	*sqlite.Store
	entered chan struct{}
	once    sync.Once
}

func (s *blockingFinalizeStore) Finalize(ctx context.Context, result model.Finalize) error {
	blocked := false
	s.once.Do(func() {
		blocked = true
		close(s.entered)
	})
	if blocked {
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Store.Finalize(ctx, result)
}

func TestStopCancelsBlockedFinalizationAndAllowsRecovery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "blocked-finalize.db")
	store, err := sqlite.Open(path, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	start := time.Date(2026, 7, 30, 6, 0, 0, 0, time.UTC)
	if _, err := store.Initialize(context.Background(), start); err != nil {
		t.Fatal(err)
	}
	cfg := engineConfig(path, server.URL, 3, 1)
	cfg.Database.LeaseDuration = config.Duration{Duration: time.Second}
	fakeClock := &clock.Fixed{Time: start}
	wrapped := &blockingFinalizeStore{Store: store, entered: make(chan struct{})}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := New(cfg, wrapped, httpdelivery.New("test"), fakeClock, midpointRandom{},
		observability.New(1), logger, "blocked-finalize")
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = eng.Stop(ctx)
	}()
	insertAt(t, store, "blocked-finalize", start)
	select {
	case <-wrapped.entered:
	case <-time.After(time.Second):
		t.Fatal("finalization did not start")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	startedStop := time.Now()
	err = eng.Stop(stopCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(startedStop); elapsed > 250*time.Millisecond {
		t.Fatalf("Stop() exceeded bounded deadline: %s", elapsed)
	}
	waitForEngineDone(t, eng, time.Second)
	retained, err := store.Get(context.Background(), "blocked-finalize")
	if err != nil {
		t.Fatal(err)
	}
	if retained.Status != model.StatusProcessing || retained.Attempts != 0 {
		t.Fatalf("cancelled finalization changed state: %+v", retained)
	}

	fakeClock.Advance(2 * time.Second)
	recovery := New(cfg, store, httpdelivery.New("test"), fakeClock, midpointRandom{},
		observability.New(1), logger, "finalize-recovery")
	if err := recovery.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, func() bool {
		event, getErr := store.Get(context.Background(), "blocked-finalize")
		return getErr == nil && event.Status == model.StatusDelivered
	})
	stopEngine(t, recovery)
}

func TestConcurrentRepeatedStopCallsDoNotLeak(t *testing.T) {
	baseline := runtime.NumGoroutine()
	transport := newBlockingOnceTransport()
	eng, store := setupEngine(t, "http://delivery.invalid", 3, 1)
	eng.delivery = deliveryClient(transport)
	eng.cfg.Destinations["demo"] = config.Destination{
		URL: "http://delivery.invalid", Timeout: config.Duration{Duration: 10 * time.Second},
		Retry: eng.cfg.Destinations["demo"].Retry,
	}
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = eng.Stop(ctx)
	}()
	insert(t, store, "concurrent-stop")
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("delivery did not start")
	}

	const callers = 16
	results := make(chan error, callers)
	var waiters sync.WaitGroup
	waiters.Add(callers)
	for range callers {
		go func() {
			defer waiters.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			results <- eng.Stop(ctx)
		}()
	}
	waiters.Wait()
	close(results)
	for err := range results {
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("concurrent Stop() error = %v", err)
		}
	}
	waitForEngineDone(t, eng, time.Second)
	if err := eng.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() after completion = %v", err)
	}
	eventually(t, 2*time.Second, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+4
	})
}

func waitForEngineDone(t *testing.T, eng *Engine, timeout time.Duration) {
	t.Helper()
	select {
	case <-eng.Done():
	case <-time.After(timeout):
		t.Fatal("engine workers did not stop")
	}
}
