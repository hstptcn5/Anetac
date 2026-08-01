package config

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration struct{ time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	value, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", n.Value, err)
	}
	d.Duration = value
	return nil
}

func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

type Config struct {
	Version      int                    `yaml:"version"`
	Database     Database               `yaml:"database"`
	Server       Server                 `yaml:"server"`
	Logging      Logging                `yaml:"logging"`
	Destinations map[string]Destination `yaml:"destinations"`
}

type Database struct {
	Path            string   `yaml:"path"`
	BusyTimeout     Duration `yaml:"busy_timeout"`
	PollInterval    Duration `yaml:"poll_interval"`
	Workers         int      `yaml:"workers"`
	BatchSize       int      `yaml:"batch_size"`
	LeaseDuration   Duration `yaml:"lease_duration"`
	MaxPayloadBytes int64    `yaml:"max_payload_bytes"`
	AutoInit        bool     `yaml:"auto_init"`
}

type Server struct {
	Listen          string   `yaml:"listen"`
	ShutdownTimeout Duration `yaml:"shutdown_timeout"`
	APIKeyEnv       string   `yaml:"api_key_env"`
}

type Logging struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type Destination struct {
	URL     string            `yaml:"url"`
	Timeout Duration          `yaml:"timeout"`
	Headers map[string]string `yaml:"headers"`
	HMAC    *HMAC             `yaml:"hmac"`
	Retry   Retry             `yaml:"retry"`
}

type HMAC struct {
	SecretEnv string `yaml:"secret_env"`
}

type Retry struct {
	MaxAttempts     int      `yaml:"max_attempts"`
	BaseDelay       Duration `yaml:"base_delay"`
	MaxDelay        Duration `yaml:"max_delay"`
	HonorRetryAfter bool     `yaml:"honor_retry_after"`
}

var envPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

var protectedHeaders = []string{
	"Host", "Content-Length", "Content-Type", "User-Agent", "Idempotency-Key",
	"X-Anetac-Event-ID", "X-Anetac-Delivery-ID", "X-Anetac-Generation",
	"X-Anetac-Topic", "X-Anetac-Attempt", "X-Anetac-Timestamp", "X-Anetac-Signature",
	"X-Catena-Command-ID", "X-Correlation-ID", "X-Causation-ID",
}

func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	return Parse(data, os.LookupEnv)
}

func Parse(data []byte, lookup func(string) (string, bool)) (Config, error) {
	var expandErr error
	expanded := envPattern.ReplaceAllStringFunc(string(data), func(match string) string {
		name := envPattern.FindStringSubmatch(match)[1]
		value, ok := lookup(name)
		if !ok {
			expandErr = fmt.Errorf("required environment variable %s is not set", name)
			return match
		}
		return value
	})
	if expandErr != nil {
		return Config{}, expandErr
	}
	cfg := defaults()
	decoder := yaml.NewDecoder(bytes.NewBufferString(expanded))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	if err := cfg.Validate(lookup); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func defaults() Config {
	return Config{
		Version: 1,
		Database: Database{
			BusyTimeout: Duration{5 * time.Second}, PollInterval: Duration{500 * time.Millisecond},
			Workers: 4, BatchSize: 4, LeaseDuration: Duration{45 * time.Second},
			MaxPayloadBytes: 1 << 20,
		},
		Server:  Server{Listen: "127.0.0.1:8787", ShutdownTimeout: Duration{20 * time.Second}},
		Logging: Logging{Level: "info", Format: "text"},
	}
}

func (c Config) Validate(lookup func(string) (string, bool)) error {
	if c.Version != 1 {
		return fmt.Errorf("unsupported config version %d", c.Version)
	}
	if strings.TrimSpace(c.Database.Path) == "" {
		return errors.New("database.path must not be empty")
	}
	if c.Database.Workers < 1 || c.Database.Workers > 256 {
		return errors.New("database.workers must be between 1 and 256")
	}
	if c.Database.BatchSize < 1 || c.Database.BatchSize > 256 {
		return errors.New("database.batch_size must be between 1 and 256")
	}
	if c.Database.PollInterval.Duration < 10*time.Millisecond {
		return errors.New("database.poll_interval must be at least 10ms")
	}
	if c.Database.BusyTimeout.Duration <= 0 || c.Database.LeaseDuration.Duration <= 0 {
		return errors.New("busy_timeout and lease_duration must be positive")
	}
	if c.Database.MaxPayloadBytes <= 0 {
		return errors.New("database.max_payload_bytes must be positive")
	}
	if len(c.Destinations) == 0 {
		return errors.New("at least one destination is required")
	}
	var maxTimeout time.Duration
	for alias, destination := range c.Destinations {
		if strings.TrimSpace(alias) == "" {
			return errors.New("destination alias must not be empty")
		}
		if err := validateDestination(alias, destination, lookup); err != nil {
			return err
		}
		maxTimeout = max(maxTimeout, destination.Timeout.Duration)
	}
	if c.Database.LeaseDuration.Duration < maxTimeout+5*time.Second {
		return fmt.Errorf("database.lease_duration must be at least maximum destination timeout plus 5s")
	}
	if c.Logging.Level != "debug" && c.Logging.Level != "info" && c.Logging.Level != "warn" && c.Logging.Level != "error" {
		return fmt.Errorf("logging.level must be debug, info, warn, or error")
	}
	if c.Logging.Format != "text" && c.Logging.Format != "json" {
		return fmt.Errorf("logging.format must be text or json")
	}
	host, _, err := net.SplitHostPort(c.Server.Listen)
	if err != nil {
		return fmt.Errorf("server.listen: %w", err)
	}
	apiKeyEnv := strings.TrimSpace(c.Server.APIKeyEnv)
	if !isLoopback(host) && apiKeyEnv == "" {
		return errors.New("server.api_key_env is required for non-loopback listen addresses")
	}
	if apiKeyEnv != "" {
		if value, ok := lookup(apiKeyEnv); !ok || value == "" {
			return fmt.Errorf("server API key environment variable %s is not set or empty", apiKeyEnv)
		}
	}
	if c.Server.ShutdownTimeout.Duration <= 0 {
		return errors.New("server.shutdown_timeout must be positive")
	}
	return nil
}

func validateDestination(alias string, d Destination, lookup func(string) (string, bool)) error {
	u, err := url.Parse(d.URL)
	if err != nil || !u.IsAbs() || u.Host == "" {
		return fmt.Errorf("destination %q has an invalid absolute URL", alias)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("destination %q URL scheme must be http or https", alias)
	}
	if u.User != nil {
		return fmt.Errorf("destination %q URL must not contain credentials", alias)
	}
	if d.Timeout.Duration <= 0 {
		return fmt.Errorf("destination %q timeout must be positive", alias)
	}
	if d.Retry.MaxAttempts < 1 || d.Retry.MaxAttempts > 1000 {
		return fmt.Errorf("destination %q retry.max_attempts must be between 1 and 1000", alias)
	}
	if d.Retry.BaseDelay.Duration <= 0 || d.Retry.MaxDelay.Duration <= 0 ||
		d.Retry.BaseDelay.Duration > d.Retry.MaxDelay.Duration {
		return fmt.Errorf("destination %q retry delays are invalid", alias)
	}
	for name := range d.Headers {
		canonical := http.CanonicalHeaderKey(name)
		if slices.Contains(protectedHeaders, canonical) {
			return fmt.Errorf("destination %q cannot override protected header %s", alias, canonical)
		}
	}
	if d.HMAC != nil {
		if d.HMAC.SecretEnv == "" {
			return fmt.Errorf("destination %q hmac.secret_env must not be empty", alias)
		}
		if value, ok := lookup(d.HMAC.SecretEnv); !ok || value == "" {
			return fmt.Errorf("destination %q HMAC environment variable %s is not set", alias, d.HMAC.SecretEnv)
		}
	}
	return nil
}

func isLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c Config) APIKey(lookup func(string) (string, bool)) (string, error) {
	apiKeyEnv := strings.TrimSpace(c.Server.APIKeyEnv)
	if apiKeyEnv == "" {
		return "", nil
	}
	value, ok := lookup(apiKeyEnv)
	if !ok || value == "" {
		return "", fmt.Errorf("server API key environment variable %s is not set or empty", apiKeyEnv)
	}
	return value, nil
}
