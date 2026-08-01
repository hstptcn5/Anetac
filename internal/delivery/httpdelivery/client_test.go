package httpdelivery

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/model"
)

func testEvent() model.Event {
	return model.Event{
		ID: "evt_1", Topic: "order.created", Destination: "demo",
		Payload: json.RawMessage(`{"order_id":"o1"}`), Generation: 0,
		CreatedAtMS: time.Date(2026, 7, 30, 5, 0, 0, 0, time.UTC).UnixMilli(),
		CommandID:   "cmd_1", CorrelationID: "flow_1", CausationID: "cmd_1",
	}
}

func destination(url string) config.Destination {
	return config.Destination{URL: url, Timeout: config.Duration{Duration: time.Second}}
}

func TestStatusClassification(t *testing.T) {
	tests := []struct {
		status    int
		retryable bool
		code      string
	}{
		{200, false, ""}, {201, false, ""}, {204, false, ""},
		{302, false, "redirect_rejected"}, {400, false, "http_4xx"},
		{408, true, "http_408"}, {425, true, "http_425"},
		{429, true, "http_429"}, {500, true, "http_5xx"},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
			}))
			defer server.Close()
			client := NewWithHTTPClient("test", server.Client(), func(string) (string, bool) { return "", false })
			result := client.Deliver(context.Background(), testEvent(), destination(server.URL), 1, time.Now())
			if result.Retryable != tt.retryable || result.Code != tt.code {
				t.Fatalf("got retry=%v code=%q", result.Retryable, result.Code)
			}
		})
	}
}

type nonTemporaryNetError struct{}

func (nonTemporaryNetError) Error() string   { return "connect failed" }
func (nonTemporaryNetError) Timeout() bool   { return false }
func (nonTemporaryNetError) Temporary() bool { return false }

func TestNonTemporaryNetworkErrorIsRetryable(t *testing.T) {
	code, retryable := classifyTransport(nonTemporaryNetError{})
	if code != "transport_error" || !retryable {
		t.Fatalf("got code=%q retryable=%v", code, retryable)
	}
}

func TestStableBodyHeadersAndHMAC(t *testing.T) {
	var mu sync.Mutex
	var bodies [][]byte
	var keys, attempts, commands, correlations, causations []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, body)
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		attempts = append(attempts, r.Header.Get("X-Anetac-Attempt"))
		commands = append(commands, r.Header.Get("X-Catena-Command-ID"))
		correlations = append(correlations, r.Header.Get("X-Correlation-ID"))
		causations = append(causations, r.Header.Get("X-Causation-ID"))
		mu.Unlock()
		if !Verify([]byte("secret"), r.Header.Get("X-Anetac-Timestamp"), body,
			r.Header.Get("X-Anetac-Signature")) {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := NewWithHTTPClient("v0.1.0", server.Client(), func(name string) (string, bool) {
		return "secret", name == "HMAC_SECRET"
	})
	dest := destination(server.URL)
	dest.Headers = map[string]string{"X-Customer": "value"}
	dest.HMAC = &config.HMAC{SecretEnv: "HMAC_SECRET"}
	now := time.Unix(1_800_000_000, 0)
	client.Deliver(context.Background(), testEvent(), dest, 1, now)
	client.Deliver(context.Background(), testEvent(), dest, 2, now)
	if string(bodies[0]) != string(bodies[1]) {
		t.Fatal("body changed across retries")
	}
	if keys[0] != "evt_1:0" || keys[0] != keys[1] {
		t.Fatalf("unstable idempotency key: %v", keys)
	}
	if attempts[0] != "1" || attempts[1] != "2" {
		t.Fatalf("attempt headers: %v", attempts)
	}
	if commands[0] != "cmd_1" || correlations[0] != "flow_1" || causations[0] != "cmd_1" {
		t.Fatalf("correlation headers missing: command=%v correlation=%v causation=%v",
			commands, correlations, causations)
	}
}

func TestInvalidPayloadTimeoutRedirectAndBoundedBody(t *testing.T) {
	client := New("test")
	bad := testEvent()
	bad.Payload = []byte("{")
	if result := client.Deliver(context.Background(), bad, destination("http://127.0.0.1"), 1, time.Now()); result.Code != "invalid_payload_json" {
		t.Fatalf("invalid payload code: %s", result.Code)
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slow.Close()
	dest := destination(slow.URL)
	dest.Timeout = config.Duration{Duration: 10 * time.Millisecond}
	result := client.Deliver(context.Background(), testEvent(), dest, 1, time.Now())
	if result.Code != "request_timeout" || !result.Retryable {
		t.Fatalf("timeout result: %+v", result)
	}

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	defer redirect.Close()
	result = client.Deliver(context.Background(), testEvent(), destination(redirect.URL), 1, time.Now())
	if result.Code != "redirect_rejected" {
		t.Fatalf("redirect result: %+v", result)
	}

	large := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(make([]byte, 32<<10))
	}))
	defer large.Close()
	result = client.Deliver(context.Background(), testEvent(), destination(large.URL), 1, time.Now())
	if len(result.Summary) > 1024 {
		t.Fatalf("response summary is unbounded: %d", len(result.Summary))
	}

	result = client.Deliver(context.Background(), testEvent(),
		destination("http://127.0.0.1:1/events?token=must-not-persist"), 1, time.Now())
	if strings.Contains(result.Summary, "must-not-persist") {
		t.Fatalf("URL query leaked into error summary: %s", result.Summary)
	}
}
