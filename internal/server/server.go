package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"sort"
	"time"

	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/observability"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

type Operational struct {
	version    string
	instanceID string
	cfg        config.Config
	store      *sqlite.Store
	metrics    *observability.Metrics
	ready      func() bool
	apiKey     string
	startedAt  time.Time
}

func New(
	version, instanceID string,
	cfg config.Config,
	store *sqlite.Store,
	metrics *observability.Metrics,
	ready func() bool,
	apiKey string,
) *Operational {
	return &Operational{
		version: version, instanceID: instanceID, cfg: cfg, store: store,
		metrics: metrics, ready: ready, apiKey: apiKey, startedAt: time.Now().UTC(),
	}
}

func (o *Operational) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", o.health)
	mux.HandleFunc("GET /readyz", o.readiness)
	mux.Handle("GET /v1/status", o.protect(http.HandlerFunc(o.status)))
	mux.Handle("GET /metrics", o.protect(http.HandlerFunc(o.prometheus)))
	return mux
}

func (o *Operational) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (o *Operational) readiness(w http.ResponseWriter, r *http.Request) {
	if !o.ready() || o.store.Ping(r.Context()) != nil || o.store.ValidateSchema(r.Context()) != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (o *Operational) status(w http.ResponseWriter, r *http.Request) {
	counts, err := o.store.Counts(r.Context(), time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "database unavailable"})
		return
	}
	destinations := make([]string, 0, len(o.cfg.Destinations))
	for name := range o.cfg.Destinations {
		destinations = append(destinations, name)
	}
	sort.Strings(destinations)
	writeJSON(w, http.StatusOK, map[string]any{
		"version": o.version, "uptime_seconds": time.Since(o.startedAt).Seconds(),
		"instance_id": o.instanceID, "workers": o.cfg.Database.Workers,
		"destinations": destinations, "pending": counts.Pending, "processing": counts.Processing,
		"delivered": counts.Delivered, "dead": counts.Dead,
		"oldest_pending_age_seconds": counts.OldestPendingAgeSeconds,
	})
}

func (o *Operational) prometheus(w http.ResponseWriter, r *http.Request) {
	counts, err := o.store.Counts(r.Context(), time.Now().UTC())
	if err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	o.metrics.WritePrometheus(w, counts)
}

func (o *Operational) protect(next http.Handler) http.Handler {
	if o.apiKey == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		if len(auth) <= len(prefix) || auth[:len(prefix)] != prefix ||
			!secureEqual(auth[len(prefix):], o.apiKey) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func secureEqual(a, b string) bool {
	ha, hb := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func Shutdown(ctx context.Context, srv *http.Server) error {
	return srv.Shutdown(ctx)
}
