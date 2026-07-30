package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hstptcn5/Anetac/internal/clock"
	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/delivery/httpdelivery"
	"github.com/hstptcn5/Anetac/internal/model"
	"github.com/hstptcn5/Anetac/internal/observability"
	"github.com/hstptcn5/Anetac/internal/retry"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

type Engine struct {
	cfg        config.Config
	store      eventStore
	delivery   *httpdelivery.Client
	clock      clock.Clock
	random     retry.Random
	metrics    *observability.Metrics
	logger     *slog.Logger
	instanceID string

	jobs           chan model.Event
	slots          chan struct{}
	claimCancel    context.CancelFunc
	deliveryCancel context.CancelFunc
	dispatcherDone chan struct{}
	workersDone    chan struct{}
	stopOnce       sync.Once
	started        atomic.Bool
}

type eventStore interface {
	Claim(context.Context, time.Time, int, time.Duration, string) (sqlite.ClaimResult, error)
	Finalize(context.Context, model.Finalize) error
}

func New(
	cfg config.Config,
	store eventStore,
	delivery *httpdelivery.Client,
	clk clock.Clock,
	random retry.Random,
	metrics *observability.Metrics,
	logger *slog.Logger,
	instanceID string,
) *Engine {
	return &Engine{
		cfg: cfg, store: store, delivery: delivery, clock: clk, random: random,
		metrics: metrics, logger: logger, instanceID: instanceID,
		jobs:           make(chan model.Event, cfg.Database.Workers),
		slots:          make(chan struct{}, cfg.Database.Workers),
		dispatcherDone: make(chan struct{}), workersDone: make(chan struct{}),
	}
}

func (e *Engine) Start(parent context.Context) error {
	if !e.started.CompareAndSwap(false, true) {
		return errors.New("engine already started")
	}
	claimCtx, claimCancel := context.WithCancel(parent)
	deliveryCtx, deliveryCancel := context.WithCancel(context.Background())
	e.claimCancel, e.deliveryCancel = claimCancel, deliveryCancel
	for range e.cfg.Database.Workers {
		e.slots <- struct{}{}
	}
	var workers sync.WaitGroup
	workers.Add(e.cfg.Database.Workers)
	for i := range e.cfg.Database.Workers {
		go func(worker int) {
			defer workers.Done()
			for event := range e.jobs {
				e.process(deliveryCtx, event)
				e.slots <- struct{}{}
			}
		}(i)
	}
	go func() {
		defer close(e.dispatcherDone)
		defer close(e.jobs)
		e.dispatch(claimCtx)
	}()
	go func() {
		workers.Wait()
		close(e.workersDone)
	}()
	return nil
}

func (e *Engine) Ready() bool { return e.started.Load() }

func (e *Engine) Done() <-chan struct{} { return e.workersDone }

func (e *Engine) Stop(ctx context.Context) error {
	e.stopOnce.Do(func() {
		e.started.Store(false)
		if e.claimCancel != nil {
			e.claimCancel()
		}
	})
	select {
	case <-e.workersDone:
		if e.deliveryCancel != nil {
			e.deliveryCancel()
		}
		return nil
	case <-ctx.Done():
		if e.deliveryCancel != nil {
			e.deliveryCancel()
		}
		return ctx.Err()
	}
}

func (e *Engine) dispatch(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		available := e.takeSlots(e.cfg.Database.BatchSize)
		if available > 0 {
			owner := e.instanceID + ":" + randomToken()
			claim, err := e.store.Claim(ctx, e.clock.Now(), available, e.cfg.Database.LeaseDuration.Duration, owner)
			if err != nil {
				e.releaseSlots(available)
				if ctx.Err() == nil {
					e.metrics.Add("anetac_database_errors_total", 1, "operation", "claim")
					e.logger.Error("claim events", "error", err)
				}
			} else {
				e.releaseSlots(available - len(claim.Events))
				e.metrics.Add("anetac_events_claimed_total", float64(len(claim.Events)))
				e.metrics.Add("anetac_expired_leases_recovered_total", float64(claim.Recovered))
				for _, event := range claim.Events {
					select {
					case e.jobs <- event:
					case <-ctx.Done():
						return
					}
				}
			}
		}
		timer.Reset(e.cfg.Database.PollInterval.Duration)
	}
}

func (e *Engine) takeSlots(limit int) int {
	count := 0
	for count < limit {
		select {
		case <-e.slots:
			count++
		default:
			return count
		}
	}
	return count
}

func (e *Engine) releaseSlots(count int) {
	for range count {
		e.slots <- struct{}{}
	}
}

func (e *Engine) process(ctx context.Context, event model.Event) {
	started := e.clock.Now()
	attempt := event.Attempts + 1
	destination, exists := e.cfg.Destinations[event.Destination]
	if !exists {
		e.finalize(ctx, event, attempt, started, httpdelivery.Result{
			Code: "destination_not_found", Summary: "destination alias is not configured",
		}, false)
		return
	}
	if !json.Valid(event.Payload) {
		e.finalize(ctx, event, attempt, started, httpdelivery.Result{
			Code: "invalid_payload_json", Summary: "event payload is not valid JSON",
		}, false)
		return
	}
	if int64(len(event.Payload)) > e.cfg.Database.MaxPayloadBytes {
		e.finalize(ctx, event, attempt, started, httpdelivery.Result{
			Code: "payload_too_large", Summary: "event payload exceeds configured maximum",
		}, false)
		return
	}
	result := e.delivery.Deliver(ctx, event, destination, attempt, started)
	if result.Code == "shutdown_cancelled" {
		e.logger.Warn("delivery cancelled; lease retained for recovery",
			"event_id", event.ID, "delivery_id", event.DeliveryID(), "destination", event.Destination)
		return
	}
	e.finalize(ctx, event, attempt, started, result, result.Retryable)
}

func (e *Engine) finalize(
	ctx context.Context,
	event model.Event,
	attempt int,
	started time.Time,
	result httpdelivery.Result,
	retryable bool,
) {
	finished := e.clock.Now()
	outcome := "permanent_failure"
	next := int64(0)
	code := result.Code
	var codePtr, summaryPtr *string
	if code != "" {
		codePtr = &code
	}
	if result.Summary != "" {
		summary := result.Summary
		summaryPtr = &summary
	}
	if result.HTTPStatus != nil && *result.HTTPStatus >= 200 && *result.HTTPStatus <= 299 {
		outcome, codePtr, summaryPtr = "delivered", nil, nil
	} else if retryable && attempt < e.cfg.Destinations[event.Destination].Retry.MaxAttempts {
		destination := e.cfg.Destinations[event.Destination]
		delay := retry.FullJitter(destination.Retry.BaseDelay.Duration,
			destination.Retry.MaxDelay.Duration, attempt, e.random)
		if destination.Retry.HonorRetryAfter && result.RetryAfter != "" {
			if parsed, ok := retry.ParseRetryAfter(result.RetryAfter, finished, destination.Retry.MaxDelay.Duration); ok {
				delay = parsed
			}
		}
		next = finished.Add(delay).UnixMilli()
		if result.HTTPStatus == nil {
			outcome = "transport_error"
		} else {
			outcome = "retry_scheduled"
		}
	} else if retryable {
		code = "attempts_exhausted"
		codePtr = &code
	}
	f := model.Finalize{
		EventID: event.ID, LeaseOwner: dereference(event.LeaseOwner), Generation: event.Generation,
		Attempt: attempt, Destination: event.Destination, StartedAtMS: started.UnixMilli(),
		FinishedAtMS: finished.UnixMilli(), Outcome: outcome, HTTPStatus: result.HTTPStatus,
		ErrorCode: codePtr, ErrorMessage: summaryPtr, NextAvailable: next,
	}
	err := e.store.Finalize(ctx, f)
	if errors.Is(err, sqlite.ErrLeaseLost) {
		e.metrics.Add("anetac_lease_lost_total", 1)
		e.logger.Warn("lease ownership lost", "event_id", event.ID, "delivery_id", event.DeliveryID())
		return
	}
	if err != nil {
		e.metrics.Add("anetac_database_errors_total", 1, "operation", "finalize")
		e.logger.Error("finalize delivery", "event_id", event.ID, "error", err)
		return
	}
	e.metrics.Add("anetac_delivery_attempts_total", 1,
		"destination", event.Destination, "outcome", outcome)
	e.metrics.ObserveDelivery(event.Destination, finished.Sub(started).Seconds())
	switch outcome {
	case "delivered":
		e.metrics.Add("anetac_events_delivered_total", 1, "destination", event.Destination)
	case "retry_scheduled", "transport_error":
		e.metrics.Add("anetac_events_retried_total", 1,
			"destination", event.Destination, "reason", result.Code)
	default:
		e.metrics.Add("anetac_events_dead_total", 1,
			"destination", event.Destination, "reason", code)
	}
	e.logger.Info("delivery finalized",
		"event_id", event.ID, "delivery_id", event.DeliveryID(), "generation", event.Generation,
		"destination", event.Destination, "attempt", attempt, "outcome", outcome,
		"http_status", result.HTTPStatus, "error_code", codePtr)
}

func randomToken() string {
	var data [12]byte
	if _, err := rand.Read(data[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(data[:])
}

func dereference(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
