package config

import (
	"strings"
	"testing"
)

const validConfig = `
version: 1
database:
  path: ./test.db
  busy_timeout: 1s
  poll_interval: 20ms
  workers: 2
  batch_size: 2
  lease_duration: 7s
  max_payload_bytes: 1024
  auto_init: false
server:
  listen: 127.0.0.1:8787
  shutdown_timeout: 2s
  api_key_env: ""
logging:
  level: info
  format: text
destinations:
  demo:
    url: http://127.0.0.1:9090/events
    timeout: 1s
    headers:
      Authorization: "Bearer ${TOKEN}"
    retry:
      max_attempts: 3
      base_delay: 10ms
      max_delay: 1s
      honor_retry_after: true
`

func env(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestParseStrictAndEnvironment(t *testing.T) {
	cfg, err := Parse([]byte(validConfig), env(map[string]string{"TOKEN": "secret"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Destinations["demo"].Headers["Authorization"] != "Bearer secret" {
		t.Fatal("environment value was not expanded")
	}
	_, err = Parse([]byte(validConfig), env(nil))
	if err == nil || !strings.Contains(err.Error(), "TOKEN") {
		t.Fatalf("expected missing environment error, got %v", err)
	}
	unknown := strings.Replace(validConfig, "version: 1", "version: 1\nunknown: true", 1)
	if _, err := Parse([]byte(unknown), env(map[string]string{"TOKEN": "x"})); err == nil {
		t.Fatal("unknown field was accepted")
	}
}

func TestValidationRejectsUnsafeValues(t *testing.T) {
	tests := map[string]string{
		"credentials": strings.Replace(validConfig, "http://127.0.0.1:9090", "http://u:p@127.0.0.1:9090", 1),
		"scheme":      strings.Replace(validConfig, "http://127.0.0.1:9090", "file:///tmp/hook", 1),
		"header":      strings.Replace(validConfig, "Authorization:", "Idempotency-Key:", 1),
		"lease":       strings.Replace(validConfig, "lease_duration: 7s", "lease_duration: 5s", 1),
	}
	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(data), env(map[string]string{"TOKEN": "x"})); err == nil {
				t.Fatal("unsafe configuration was accepted")
			}
		})
	}
}

func TestOperationalAPIKeyValidation(t *testing.T) {
	tests := []struct {
		name    string
		listen  string
		keyEnv  string
		values  map[string]string
		wantErr bool
	}{
		{name: "loopback without configured key", listen: "127.0.0.1:8787"},
		{name: "loopback with present key", listen: "127.0.0.1:8787", keyEnv: "OPS_KEY", values: map[string]string{"OPS_KEY": "secret"}},
		{name: "loopback with missing key", listen: "127.0.0.1:8787", keyEnv: "OPS_KEY", wantErr: true},
		{name: "loopback with empty key", listen: "127.0.0.1:8787", keyEnv: "OPS_KEY", values: map[string]string{"OPS_KEY": ""}, wantErr: true},
		{name: "non-loopback without configured key", listen: "0.0.0.0:8787", wantErr: true},
		{name: "non-loopback with present key", listen: "0.0.0.0:8787", keyEnv: "OPS_KEY", values: map[string]string{"OPS_KEY": "secret"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := strings.Replace(validConfig, "127.0.0.1:8787", tt.listen, 1)
			if tt.keyEnv != "" {
				data = strings.Replace(data, `api_key_env: ""`, "api_key_env: "+tt.keyEnv, 1)
			}
			values := map[string]string{"TOKEN": "x"}
			for name, value := range tt.values {
				values[name] = value
			}
			cfg, err := Parse([]byte(data), env(values))
			if (err != nil) != tt.wantErr {
				t.Fatalf("Parse() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil {
				key, keyErr := cfg.APIKey(env(values))
				if keyErr != nil {
					t.Fatal(keyErr)
				}
				if tt.keyEnv == "" && key != "" {
					t.Fatalf("unexpected key %q", key)
				}
				if tt.keyEnv != "" && key != "secret" {
					t.Fatalf("resolved key = %q", key)
				}
			}
		})
	}
}

func TestAPIKeyLookupNeverFailsOpen(t *testing.T) {
	cfg := Config{Server: Server{APIKeyEnv: "OPS_KEY"}}
	for name, lookup := range map[string]func(string) (string, bool){
		"missing": env(nil),
		"empty":   env(map[string]string{"OPS_KEY": ""}),
	} {
		t.Run(name, func(t *testing.T) {
			if key, err := cfg.APIKey(lookup); err == nil || key != "" {
				t.Fatalf("APIKey() = %q, %v; want configuration error", key, err)
			}
		})
	}
}
