// Package config loads slotgate's YAML configuration and applies env overrides.
//
// A missing config file is not an error: the documented defaults from
// RESEARCH.md section 7 are used instead. An unreadable file or an invalid
// value is an error, so the process always fails fast with a clear message
// instead of starting with a partially applied configuration.
//
// No configuration value is a secret: slotgate never reads or logs the
// client's Authorization header, so nothing here needs redaction.
package config

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Env variable names that override file values.
const (
	EnvListen   = "SLOTGATE_LISTEN"
	EnvUpstream = "SLOTGATE_UPSTREAM"
	EnvCapacity = "SLOTGATE_CAPACITY"
	EnvConfig   = "SLOTGATE_CONFIG"
)

// Defaults returns the documented default configuration.
func Defaults() Config {
	return Config{
		Listen:   "127.0.0.1:8790",
		Upstream: "https://api.electronhub.ai/v1",
		Capacity: 5,
		Weights: map[string]float64{
			"glm-5.3:dev":             2,
			"deepseek-v4.1-flash:dev": 1,
			"minimax-m2.7:dev":        1,
			"qwen3.8-27b:dev":         1,
			"mimo-v2.6-flash:dev":     0.5,
			"glm-5.3-flash:dev":       0.5,
		},
		DefaultWeight: 1,
		Starts:        Starts{PerMinute: 20, Burst: 8},
		Retry:         Retry{Attempts: 10, BaseDelayMS: 800, MaxDelayMS: 30000, MaxTotalMS: 300000},
		Admission:     Admission{StarvationMS: 30000},
		HoldWarnMS:    900000,
		Log:           Log{Format: "text", Level: "info"},
	}
}

// Config is slotgate's runtime configuration.
type Config struct {
	Listen        string             `yaml:"listen"`
	Upstream      string             `yaml:"upstream"`
	Capacity      float64            `yaml:"capacity"`
	Weights       map[string]float64 `yaml:"weights"`
	DefaultWeight float64            `yaml:"default_weight"`
	Starts        Starts             `yaml:"starts"`
	Retry         Retry              `yaml:"retry"`
	Admission     Admission          `yaml:"admission"`
	HoldWarnMS    int                `yaml:"hold_warn_ms"`
	Log           Log                `yaml:"log"`

	// resolved caches the scaled weight table built by Load. It is derived
	// state, not configuration, so it is unexported and not decoded from YAML.
	resolved Table
}

// Table returns the resolved weight table. Load resolves and caches it once; a
// Config built by Defaults (or adjusted in a test) resolves it on first use, so
// the limiter and the proxy never re-scale floats per request.
func (c Config) Table() (Table, error) {
	if c.resolved.weights != nil {
		return c.resolved, nil
	}
	return c.resolveTable()
}

// resolveTable scales capacity, default_weight and every model weight into the
// integer table the limiter uses. Duplicate keys after normalization are
// rejected: the table would otherwise resolve the same client model two ways.
//
// It does not rely on Validate having run, because Table() is public on any
// Config. Every value is checked here: non-finite and out-of-range values are
// errors, not conversions into a bogus integer.
func (c Config) resolveTable() (Table, error) {
	capacity, err := scaled(c.Capacity)
	if err != nil {
		return Table{}, fmt.Errorf("capacity: %w", err)
	}
	if capacity <= 0 {
		return Table{}, fmt.Errorf("capacity must be > 0, got %v", c.Capacity)
	}
	defaultW, err := scaled(c.DefaultWeight)
	if err != nil {
		return Table{}, fmt.Errorf("default_weight: %w", err)
	}
	// An unlisted model must be admittable, or every request for it can only
	// fail on context cancellation once the semaphore lands.
	if defaultW > capacity {
		return Table{}, fmt.Errorf("default_weight %v exceeds capacity %v", c.DefaultWeight, c.Capacity)
	}
	weights := make(map[string]int64, len(c.Weights))
	origin := make(map[string]string, len(c.Weights))
	for model, raw := range c.Weights {
		key := normalizeModel(model)
		if prev, ok := origin[key]; ok {
			return Table{}, fmt.Errorf("weights[%q] and weights[%q] are the same model after normalization", prev, model)
		}
		origin[key] = model
		w, err := scaled(raw)
		if err != nil {
			return Table{}, fmt.Errorf("weights[%q]: %w", model, err)
		}
		if w > capacity {
			return Table{}, fmt.Errorf("weights[%q] = %v exceeds capacity %v", model, raw, c.Capacity)
		}
		weights[key] = w
	}
	return Table{
		capacity: capacity,
		defaultW: defaultW,
		weights:  weights,
	}, nil
}

// Starts configures the request-start token bucket.
type Starts struct {
	PerMinute int `yaml:"per_minute"`
	Burst     int `yaml:"burst"`
}

// MaxRetryAttempts bounds retry.attempts. It keeps the exponential backoff
// chain short enough that its arithmetic cannot overflow, and that a mistyped
// config cannot turn one request into a long-running retry storm.
const MaxRetryAttempts = 10

// Retry configures internal retries on 429/5xx.
//
// The defaults are sized so the absorb window is minutes rather than seconds:
// with 10 attempts, an 800 ms base and a 30 s cap the jittered backoff chain
// sums to between 70 s and 140 s, and MaxTotalMS bounds the whole window at five
// minutes whatever the other fields say (issue #32).
type Retry struct {
	Attempts    int `yaml:"attempts"`
	BaseDelayMS int `yaml:"base_delay_ms"`
	MaxDelayMS  int `yaml:"max_delay_ms"`
	// MaxTotalMS bounds the whole absorb window in milliseconds, measured from
	// the first upstream attempt. A retry whose wait would not fit the
	// remaining budget is not made, and a slot that only came free after the
	// window was spent is given back unused, so no attempt starts past the
	// budget. A retry that queues for re-admission can answer past the budget:
	// that wait is bounded only by the client's context. Zero means no ceiling,
	// which only an explicit configuration asks for: the documented default is
	// 300000 (five minutes), which leaves room for a queue wait inside
	// OpenCode's 900 s header timeout.
	MaxTotalMS int `yaml:"max_total_ms"`
}

// Admission configures out-of-order admission behaviour.
type Admission struct {
	StarvationMS int `yaml:"starvation_ms"`
}

// Log configures the logger.
type Log struct {
	Format string `yaml:"format"`
	Level  string `yaml:"level"`
}

// Load resolves the config path from path argument, then SLOTGATE_CONFIG, applies
// the file over the defaults, then applies env overrides and validates.
func Load(path string) (Config, error) {
	if path == "" {
		path = os.Getenv(EnvConfig)
	}
	cfg := Defaults()
	if path != "" {
		if err := loadFile(path, &cfg); err != nil {
			return Config{}, err
		}
	}
	if err := applyEnv(&cfg, os.Getenv); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	table, err := cfg.Table()
	if err != nil {
		return Config{}, err
	}
	cfg.resolved = table
	return cfg, nil
}

// loadFile decodes the YAML file at path over cfg. Unknown keys are rejected so
// typos fail fast instead of being silently ignored. A missing file is not an
// error: the documented defaults stay in place.
func loadFile(path string, cfg *Config) error {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read config %s: %w", path, err)
	}
	defer f.Close()
	if err := decode(f, cfg); err != nil {
		return fmt.Errorf("parse config %s: %w", path, err)
	}
	return nil
}

func decode(r io.Reader, cfg *Config) error {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// applyEnv overrides fields from environment variables obtained via getenv.
func applyEnv(cfg *Config, getenv func(string) string) error {
	if v := getenv(EnvListen); v != "" {
		cfg.Listen = v
	}
	if v := getenv(EnvUpstream); v != "" {
		cfg.Upstream = v
	}
	if v := getenv(EnvCapacity); v != "" {
		n, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return fmt.Errorf("invalid %s=%q: %w", EnvCapacity, v, err)
		}
		cfg.Capacity = n
	}
	return nil
}

// Validate checks the merged configuration for values slotgate cannot serve with.
func (c Config) Validate() error {
	if err := validateListen(c.Listen); err != nil {
		return err
	}
	if err := validateUpstream(c.Upstream); err != nil {
		return err
	}
	if !isFinite(c.Capacity) || c.Capacity <= 0 {
		return fmt.Errorf("capacity must be finite and > 0, got %v", c.Capacity)
	}
	if !isFinite(c.DefaultWeight) || c.DefaultWeight <= 0 {
		return fmt.Errorf("default_weight must be finite and > 0, got %v", c.DefaultWeight)
	}
	for model, w := range c.Weights {
		if !isFinite(w) || w <= 0 {
			return fmt.Errorf("weights[%q] must be finite and > 0, got %v", model, w)
		}
	}
	if c.Starts.PerMinute <= 0 {
		return fmt.Errorf("starts.per_minute must be > 0, got %d", c.Starts.PerMinute)
	}
	if c.Starts.Burst <= 0 {
		return fmt.Errorf("starts.burst must be > 0, got %d", c.Starts.Burst)
	}
	// The cap keeps the backoff chain bounded even with max_delay_ms unset,
	// where the exponential term keeps doubling.
	if c.Retry.Attempts < 1 || c.Retry.Attempts > MaxRetryAttempts {
		return fmt.Errorf("retry.attempts must be between 1 and %d, got %d", MaxRetryAttempts, c.Retry.Attempts)
	}
	if c.Retry.BaseDelayMS < 0 || c.Retry.MaxDelayMS < 0 || c.Retry.MaxTotalMS < 0 {
		return errors.New("retry delays must be >= 0")
	}
	if c.Admission.StarvationMS < 0 || c.HoldWarnMS < 0 {
		return errors.New("admission.starvation_ms and hold_warn_ms must be >= 0")
	}
	switch c.Log.Format {
	case "text", "json":
	default:
		return fmt.Errorf("log.format must be \"text\" or \"json\", got %q", c.Log.Format)
	}
	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log.level must be one of debug, info, warn, error; got %q", c.Log.Level)
	}
	return nil
}

func validateListen(addr string) error {
	if addr == "" {
		return errors.New("listen must not be empty")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	// Validate the port for every address, including the ":8790" form that
	// binds all interfaces; otherwise a bad port only fails later in net.Listen.
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return fmt.Errorf("invalid listen port in %q: %w", addr, err)
	}
	if host == "" {
		return nil // all interfaces, e.g. ":8790"
	}
	return nil
}

func validateUpstream(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid upstream URL %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("upstream URL %q must use http or https", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("upstream URL %q must include a host", raw)
	}
	return nil
}

// isFinite reports whether f is neither NaN nor an infinity. NaN compares
// false against every bound, so callers must reject it before range checks.
func isFinite(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// IsNotExist reports whether err means the config file was absent.
func IsNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist)
}

// WeightScale is the factor that turns the fractional slot weights the user
// configures into the integers the limiter works with (RESEARCH.md §5.1).
// Capacity is scaled the same way, so a 5-slot plan runs a capacity-10
// semaphore and no float arithmetic remains at runtime.
const WeightScale = 2

// Table is the resolved, integer-scaled weight table the limiter and the proxy
// share. It is built once, at load time, so request paths never re-parse YAML
// or scale floats.
type Table struct {
	capacity int64
	defaultW int64
	weights  map[string]int64
}

// Capacity is the scaled slot capacity, for example 10 for a 5-slot plan.
func (t Table) Capacity() int64 { return t.capacity }

// DefaultWeight is the scaled weight of an unlisted model.
func (t Table) DefaultWeight() int64 { return t.defaultW }

// Weight returns the scaled weight of model. Lookup order is exact match on the
// configured name, then the same name trimmed and case-folded; an unlisted
// model gets DefaultWeight.
func (t Table) Weight(model string) int64 {
	if w, ok := t.weights[model]; ok {
		return w
	}
	if w, ok := t.weights[normalizeModel(model)]; ok {
		return w
	}
	return t.defaultW
}

// maxScaledWeight is the exclusive upper bound on an unscaled slot weight.
// float64(math.MaxInt64) rounds up to 2^63, so this is 2^62 exactly, and a
// value at the bound would scale to 2^63, the first float64 int64 cannot
// represent. The largest accepted value, the float64 below 2^62, still scales
// to 2^63-2048.
const maxScaledWeight = float64(math.MaxInt64) / WeightScale

// scaled converts a configured slot weight into an integer, rounding up so a
// positive weight never becomes zero slots. It rejects values it cannot
// represent instead of letting Go's implementation-defined float-to-int
// conversion produce a negative or truncated integer; callers cannot rely on
// Validate having run first.
func scaled(v float64) (int64, error) {
	if !isFinite(v) {
		return 0, fmt.Errorf("%v is not a finite number", v)
	}
	if v < 0 {
		return 0, fmt.Errorf("%v must not be negative", v)
	}
	if v >= maxScaledWeight {
		return 0, fmt.Errorf("%v is too large; it must be less than %v", v, maxScaledWeight)
	}
	return int64(math.Ceil(v * WeightScale)), nil
}

// normalizeModel trims surrounding space and case-folds so a client that sends
// " GLM-5.3:dev " still hits the configured entry.
func normalizeModel(model string) string {
	return strings.ToLower(strings.TrimSpace(model))
}
