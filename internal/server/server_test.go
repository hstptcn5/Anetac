package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/observability"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

func TestOperationalEndpointsAndAuthentication(t *testing.T) {
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "ops.db"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Initialize(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		Database: config.Database{Workers: 2},
		Destinations: map[string]config.Destination{
			"demo": {URL: "http://127.0.0.1"},
		},
	}
	handler := New("v0.1.0", "instance", cfg, store, observability.New(2),
		func() bool { return true }, "secret").Handler()

	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("health=%d", response.Code)
	}

	request = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated metrics=%d", response.Code)
	}

	var statusBody string
	for _, path := range []string{"/metrics", "/v1/status", "/readyz"} {
		request = httptest.NewRequest(http.MethodGet, path, nil)
		request.Header.Set("Authorization", "Bearer secret")
		response = httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("%s=%d body=%s", path, response.Code, response.Body.String())
		}
		if path == "/v1/status" {
			statusBody = response.Body.String()
		}
	}
	if !strings.Contains(statusBody, `"pending":0`) {
		t.Fatalf("status leaks or shape changed: %s", statusBody)
	}
}

func TestSecureEqual(t *testing.T) {
	if !secureEqual("same", "same") || secureEqual("same", "different") {
		t.Fatal("constant-time comparison returned an incorrect result")
	}
}
