package httpdelivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/model"
	"github.com/hstptcn5/Anetac/internal/retry"
)

const maxResponseSummary = 8 << 10

type Client struct {
	httpClient *http.Client
	version    string
	lookupEnv  func(string) (string, bool)
}

type Result struct {
	HTTPStatus *int
	Retryable  bool
	Code       string
	Summary    string
	RetryAfter string
}

func New(version string) *Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &Client{
		httpClient: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		version:   version,
		lookupEnv: os.LookupEnv,
	}
}

func NewWithHTTPClient(version string, client *http.Client, lookup func(string) (string, bool)) *Client {
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{httpClient: client, version: version, lookupEnv: lookup}
}

func (c *Client) BuildRequest(
	ctx context.Context,
	event model.Event,
	destination config.Destination,
	attempt int,
	now time.Time,
) (*http.Request, []byte, error) {
	if !json.Valid(event.Payload) {
		return nil, nil, errors.New("invalid_payload_json")
	}
	body, err := json.Marshal(event.Envelope())
	if err != nil {
		return nil, nil, fmt.Errorf("encode event envelope: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, destination.URL, bytes.NewReader(body))
	if err != nil {
		return nil, nil, fmt.Errorf("create delivery request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "anetac/"+c.version)
	req.Header.Set("X-Anetac-Event-ID", event.ID)
	req.Header.Set("X-Anetac-Delivery-ID", event.DeliveryID())
	req.Header.Set("X-Anetac-Generation", strconv.Itoa(event.Generation))
	req.Header.Set("X-Anetac-Topic", event.Topic)
	req.Header.Set("X-Anetac-Attempt", strconv.Itoa(attempt))
	req.Header.Set("Idempotency-Key", event.DeliveryID())
	if event.CommandID != "" {
		req.Header.Set("X-Catena-Command-ID", event.CommandID)
	}
	if event.CorrelationID != "" {
		req.Header.Set("X-Correlation-ID", event.CorrelationID)
	}
	if event.CausationID != "" {
		req.Header.Set("X-Causation-ID", event.CausationID)
	}
	for name, value := range destination.Headers {
		req.Header.Set(name, value)
	}
	if destination.HMAC != nil {
		secret, ok := c.lookupEnv(destination.HMAC.SecretEnv)
		if !ok || secret == "" {
			return nil, nil, fmt.Errorf("HMAC secret environment variable %s is not set", destination.HMAC.SecretEnv)
		}
		timestamp := strconv.FormatInt(now.Unix(), 10)
		req.Header.Set("X-Anetac-Timestamp", timestamp)
		req.Header.Set("X-Anetac-Signature", "v1="+Sign([]byte(secret), timestamp, body))
	}
	return req, body, nil
}

func (c *Client) Deliver(
	ctx context.Context,
	event model.Event,
	destination config.Destination,
	attempt int,
	now time.Time,
) Result {
	requestCtx, cancel := context.WithTimeout(ctx, destination.Timeout.Duration)
	defer cancel()
	req, _, err := c.BuildRequest(requestCtx, event, destination, attempt, now)
	if err != nil {
		code := "destination_invalid"
		if err.Error() == "invalid_payload_json" {
			code = "invalid_payload_json"
		}
		return Result{Code: code, Summary: Sanitize(err.Error())}
	}
	response, err := c.httpClient.Do(req)
	if err != nil {
		code, retryable := classifyTransport(err)
		return Result{Code: code, Summary: sanitizeTransport(err, req), Retryable: retryable}
	}
	defer response.Body.Close()
	data, readErr := io.ReadAll(io.LimitReader(response.Body, maxResponseSummary+1))
	summary := strings.TrimSpace(string(data))
	if len(data) > maxResponseSummary {
		summary = string(data[:maxResponseSummary]) + "…"
	}
	if readErr != nil {
		summary = "response body read failed: " + readErr.Error()
	}
	summary = Sanitize(summary)
	status := response.StatusCode
	result := Result{HTTPStatus: &status, Summary: summary}
	switch {
	case status >= 200 && status <= 299:
		return result
	case status >= 300 && status <= 399:
		result.Code = "redirect_rejected"
	case status == http.StatusRequestTimeout:
		result.Code, result.Retryable = "http_408", true
	case status == http.StatusTooEarly:
		result.Code, result.Retryable = "http_425", true
	case status == http.StatusTooManyRequests:
		result.Code, result.Retryable, result.RetryAfter = "http_429", true, response.Header.Get("Retry-After")
	case status >= 500:
		result.Code, result.Retryable = "http_5xx", true
		if status == http.StatusServiceUnavailable {
			result.RetryAfter = response.Header.Get("Retry-After")
		}
	default:
		result.Code = "http_4xx"
	}
	return result
}

func sanitizeTransport(err error, req *http.Request) string {
	message := err.Error()
	if req != nil && req.URL != nil {
		full := req.URL.String()
		safeURL := *req.URL
		safeURL.RawQuery = ""
		safeURL.ForceQuery = false
		safeURL.User = nil
		message = strings.ReplaceAll(message, full, safeURL.String())
	}
	return Sanitize(message)
}

func Sign(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func Verify(secret []byte, timestamp string, body []byte, signature string) bool {
	expected := "v1=" + Sign(secret, timestamp, body)
	return hmac.Equal([]byte(expected), []byte(signature))
}

func classifyTransport(err error) (string, bool) {
	if errors.Is(err, context.Canceled) {
		return "shutdown_cancelled", false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "request_timeout", true
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return "connection_refused", true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "dns_error", dnsErr.IsTemporary || dnsErr.IsTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		// A transport can be safe to retry even when net.Error reports neither
		// Timeout nor Temporary. Windows connectex connection-refused errors are
		// one example; treating them as permanent would dead-letter an event
		// before a temporarily offline receiver can recover.
		return "transport_error", true
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "tls") || strings.Contains(lower, "certificate") {
		return "tls_error", true
	}
	return "transport_error", true
}

func Sanitize(value string) string {
	value = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		if r < 32 {
			return -1
		}
		return r
	}, value)
	value = strings.Join(strings.Fields(value), " ")
	if len(value) > 1024 {
		value = value[:1024]
	}
	return value
}

// Compile-time reference keeps retry classification centralized and prevents drift.
var _ = retry.RetryableStatus
