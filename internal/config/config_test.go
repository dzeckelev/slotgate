package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// clearEnv unsets every override so tests do not inherit the developer's shell.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{EnvListen, EnvUpstream, EnvCapacity, EnvConfig} {
		t.Setenv(k, "")
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "slotgate.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadMissingFileUsesDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(filepath.Join(t.TempDir(), "absent.yaml"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	def := Defaults()
	if cfg.Listen != def.Listen || cfg.Upstream != def.Upstream || cfg.Capacity != def.Capacity {
		t.Fatalf("got %+v, want defaults %+v", cfg, def)
	}
}

func TestLoadNoPathUsesDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Capacity != 5 {
		t.Fatalf("capacity = %v, want 5", cfg.Capacity)
	}
	// RESEARCH.md section 5.2: the documented default hold warning is 15 minutes.
	if got, want := cfg.HoldWarnMS, 900000; got != want {
		t.Fatalf("hold_warn_ms = %d, want %d", got, want)
	}
}

func TestLoadFileOverridesDefaults(t *testing.T) {
	clearEnv(t)
	path := writeConfig(t, `
listen: 127.0.0.1:9999
upstream: http://127.0.0.1:1234/v1
capacity: 4
weights:
  glm-5.3:dev: 2
  tiny:dev: 0.25
default_weight: 0.5
starts: {per_minute: 10, burst: 4}
retry: {attempts: 5, base_delay_ms: 100, max_delay_ms: 1000}
admission: {starvation_ms: 1000}
hold_warn_ms: 60000
log: {format: json, level: debug}
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Listen != "127.0.0.1:9999" || cfg.Upstream != "http://127.0.0.1:1234/v1" || cfg.Capacity != 4 {
		t.Fatalf("file values not applied: %+v", cfg)
	}
	if cfg.Weights["tiny:dev"] != 0.25 || cfg.DefaultWeight != 0.5 {
		t.Fatalf("weights not applied: %+v", cfg.Weights)
	}
	if cfg.Starts.PerMinute != 10 || cfg.Retry.Attempts != 5 || cfg.Admission.StarvationMS != 1000 {
		t.Fatalf("nested sections not applied: %+v", cfg)
	}
	if cfg.Log.Format != "json" || cfg.Log.Level != "debug" {
		t.Fatalf("log not applied: %+v", cfg.Log)
	}
	if got, want := cfg.HoldWarnMS, 60000; got != want {
		t.Fatalf("hold_warn_ms = %d, want %d", got, want)
	}
}

func TestLoadConfigEnvSelectsPath(t *testing.T) {
	clearEnv(t)
	path := writeConfig(t, "capacity: 3\n")
	t.Setenv(EnvConfig, path)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Capacity != 3 {
		t.Fatalf("capacity = %v, want 3", cfg.Capacity)
	}
}

func TestCapacityEnvOverridesFile(t *testing.T) {
	clearEnv(t)
	path := writeConfig(t, "capacity: 6\n")
	t.Setenv(EnvCapacity, "4")
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Capacity != 4 {
		t.Fatalf("capacity = %v, want 4 from %s", cfg.Capacity, EnvCapacity)
	}
}

func TestEnvOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv(EnvListen, "0.0.0.0:1234")
	t.Setenv(EnvUpstream, "https://example.test/v1")
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Listen != "0.0.0.0:1234" || cfg.Upstream != "https://example.test/v1" {
		t.Fatalf("env not applied: %+v", cfg)
	}
}

func TestInvalidConfigFailsFast(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		env  map[string]string
		want string
	}{
		{name: "bad yaml", yaml: "capacity: [", want: "parse config"},
		{name: "unknown key", yaml: "capcity: 4\n", want: "parse config"},
		{name: "zero capacity", yaml: "capacity: 0\n", want: "capacity"},
		{name: "nan capacity", yaml: "capacity: .nan\n", want: "capacity"},
		{name: "inf capacity", yaml: "capacity: .inf\n", want: "capacity"},
		{name: "nan default weight", yaml: "default_weight: .nan\n", want: "default_weight"},
		{name: "inf weight", yaml: "weights: {a: .inf}\n", want: "weights"},
		{name: "negative weight", yaml: "weights: {a: -1}\n", want: "weights"},
		{name: "bad listen", yaml: "listen: nonsense\n", want: "listen"},
		{name: "bad wildcard listen port", yaml: "listen: \":99999\"\n", want: "listen"},
		{name: "named wildcard listen port", yaml: "listen: \":http\"\n", want: "listen"},
		{name: "bad upstream scheme", yaml: "upstream: ftp://x/v1\n", want: "upstream"},
		{name: "bad log level", yaml: "log: {level: loud}\n", want: "log.level"},
		{name: "bad starts", yaml: "starts: {per_minute: 0, burst: 1}\n", want: "starts.per_minute"},
		{name: "negative hold warn", yaml: "hold_warn_ms: -1\n", want: "hold_warn_ms"},
		{name: "fractional hold warn", yaml: "hold_warn_ms: \"1500.5\"\n", want: "parse config"},
		{name: "hold warn overflow", yaml: "hold_warn_ms: 1e30\n", want: "parse config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := Load(writeConfig(t, tc.yaml))
			if err == nil {
				t.Fatal("want error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestInvalidCapacityEnvFailsFast(t *testing.T) {
	cases := []string{"four", "NaN", "Inf", "-Inf"}
	for _, v := range cases {
		t.Run(v, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(EnvCapacity, v)
			_, err := Load("")
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), "capacity") {
				t.Fatalf("want error mentioning capacity, got %v", err)
			}
		})
	}
}

func TestWildcardListenValid(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(writeConfig(t, "listen: \":8790\"\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Listen != ":8790" {
		t.Fatalf("listen = %q, want :8790", cfg.Listen)
	}
}

func TestLoadDefaultTable(t *testing.T) {
	clearEnv(t)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	table, err := cfg.Table()
	if err != nil {
		t.Fatalf("Table: %v", err)
	}
	if got, want := table.Capacity(), int64(10); got != want {
		t.Errorf("Table.Capacity() = %d, want %d", got, want)
	}
	if got, want := table.DefaultWeight(), int64(2); got != want {
		t.Errorf("Table.DefaultWeight() = %d, want %d", got, want)
	}
	tests := []struct {
		model string
		want  int64
	}{
		{model: "glm-5.3:dev", want: 4},
		{model: "deepseek-v4.1-flash:dev", want: 2},
		{model: "minimax-m2.7:dev", want: 2},
		{model: "qwen3.8-27b:dev", want: 2},
		{model: "mimo-v2.6-flash:dev", want: 1},
		{model: "glm-5.3-flash:dev", want: 1},
		{model: "unlisted:dev", want: 2},    // default_weight 1 slot
		{model: "", want: 2},                // empty model gets the default
		{model: "  glm-5.3:dev  ", want: 4}, // trimmed
		{model: "GLM-5.3:DEV", want: 4},     // case-folded
	}
	for _, tc := range tests {
		t.Run(tc.model, func(t *testing.T) {
			if got := table.Weight(tc.model); got != tc.want {
				t.Errorf("Table.Weight(%q) = %d, want %d", tc.model, got, tc.want)
			}
		})
	}
}

func TestTableScaling(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		model   string
		wantCap int64
		wantDef int64
		wantW   int64
	}{
		{name: "half slot halves nothing", yaml: "capacity: 5\nweights: {tiny:dev: 0.5}\n", model: "tiny:dev", wantCap: 10, wantDef: 2, wantW: 1},
		{name: "quarter weight rounds up", yaml: "capacity: 4\nweights: {tiny:dev: 0.25}\n", model: "tiny:dev", wantCap: 8, wantDef: 2, wantW: 1},
		{name: "whole slot", yaml: "capacity: 5\nweights: {m: 1}\n", model: "m", wantCap: 10, wantDef: 2, wantW: 2},
		{name: "fractional capacity", yaml: "capacity: 2.5\n", model: "x", wantCap: 5, wantDef: 2, wantW: 2},
		{name: "fractional default", yaml: "default_weight: 0.5\n", model: "x", wantCap: 10, wantDef: 1, wantW: 1},
		{name: "weight at capacity", yaml: "capacity: 5\nweights: {m: 5}\n", model: "m", wantCap: 10, wantDef: 2, wantW: 10},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			cfg, err := Load(writeConfig(t, tc.yaml))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			table, err := cfg.Table()
			if err != nil {
				t.Fatalf("Table: %v", err)
			}
			if got := table.Capacity(); got != tc.wantCap {
				t.Errorf("Table.Capacity() = %d, want %d", got, tc.wantCap)
			}
			if got := table.DefaultWeight(); got != tc.wantDef {
				t.Errorf("Table.DefaultWeight() = %d, want %d", got, tc.wantDef)
			}
			if got := table.Weight(tc.model); got != tc.wantW {
				t.Errorf("Table.Weight(%q) = %d, want %d", tc.model, got, tc.wantW)
			}
		})
	}
}

func TestLoadResolvesTableOnce(t *testing.T) {
	clearEnv(t)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// Load must have resolved the table already, so the limiter and the proxy
	// get it without any re-parsing.
	if cfg.resolved.weights == nil {
		t.Fatal("Load left the weight table unresolved, want resolved")
	}
	// Mutating the raw config afterwards must not change the resolved table.
	cfg.Weights["glm-5.3:dev"] = 1
	table, err := cfg.Table()
	if err != nil {
		t.Fatalf("Table: %v", err)
	}
	if got, want := table.Weight("glm-5.3:dev"), int64(4); got != want {
		t.Errorf("Table.Weight(%q) = %d, want %d from the table resolved at load", "glm-5.3:dev", got, want)
	}
}

func TestTableRejects(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{name: "weight above capacity", yaml: "capacity: 1\nweights: {m: 2}\n", want: "exceeds capacity"},
		{name: "default weight above capacity", yaml: "capacity: 1\ndefault_weight: 2\n", want: "default_weight 2 exceeds capacity 1"},
		{name: "huge weight does not wrap negative", yaml: "weights: {m: 1e300}\n", want: "too large"},
		{name: "huge default weight", yaml: "default_weight: 1e300\n", want: "too large"},
		{name: "huge capacity", yaml: "capacity: 1e300\n", want: "too large"},
		{name: "negative weight", yaml: "weights: {m: -1}\n", want: "weights"},
		{name: "zero weight", yaml: "weights: {m: 0}\n", want: "weights"},
		{name: "zero default weight", yaml: "default_weight: 0\n", want: "default_weight"},
		{name: "duplicate after trim and case", yaml: "weights: {\"glm:dev\": 1, \" GLM:DEV \": 1}\n", want: "same model after normalization"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			_, err := Load(writeConfig(t, tc.yaml))
			if err == nil {
				t.Fatal("want error, got nil")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestScaled(t *testing.T) {
	tests := []struct {
		name    string
		in      float64
		want    int64
		wantErr string
	}{
		{name: "half slot", in: 0.5, want: 1},
		{name: "quarter rounds up", in: 0.25, want: 1},
		{name: "whole slot", in: 2, want: 4},
		{name: "zero", in: 0, want: 0},
		{name: "negative", in: -1, wantErr: "must not be negative"},
		{name: "nan", in: math.NaN(), wantErr: "not a finite number"},
		{name: "positive infinity", in: math.Inf(1), wantErr: "not a finite number"},
		{name: "negative infinity", in: math.Inf(-1), wantErr: "not a finite number"},
		{name: "float64 overflow", in: 1e300, wantErr: "too large"},
		{name: "at max bound", in: maxScaledWeight, wantErr: "too large"},
		{name: "just above max", in: maxScaledWeight * 2, wantErr: "too large"},
		{name: "just below max bound", in: math.Nextafter(maxScaledWeight, -1), want: int64(math.Ceil(math.Nextafter(maxScaledWeight, -1) * WeightScale))},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scaled(tc.in)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("scaled(%v) error = %v, want error mentioning %q", tc.in, err, tc.wantErr)
				}
				if got != 0 {
					t.Errorf("scaled(%v) = %d on error, want 0", tc.in, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("scaled(%v): %v", tc.in, err)
			}
			if got != tc.want {
				t.Errorf("scaled(%v) = %d, want %d", tc.in, got, tc.want)
			}
		})
	}
}

// TestTableRejectsWithoutValidate covers the documented Table() use on a
// Config that never went through Load, so Validate has not run.
func TestTableRejectsWithoutValidate(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{name: "nan weight", mutate: func(c *Config) { c.Weights["m"] = math.NaN() }, want: "not a finite number"},
		{name: "overflowing weight", mutate: func(c *Config) { c.Weights["m"] = 1e300 }, want: "too large"},
		{name: "negative weight", mutate: func(c *Config) { c.Weights["m"] = -1 }, want: "must not be negative"},
		{name: "nan capacity", mutate: func(c *Config) { c.Capacity = math.NaN() }, want: "capacity"},
		{name: "zero capacity", mutate: func(c *Config) { c.Capacity = 0 }, want: "capacity must be > 0"},
		{name: "default above capacity", mutate: func(c *Config) { c.Capacity = 1; c.DefaultWeight = 2 }, want: "default_weight 2 exceeds capacity 1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Defaults()
			cfg.resolved = Table{}
			tc.mutate(&cfg)
			if _, err := cfg.Table(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Table() error = %v, want error mentioning %q", err, tc.want)
			}
		})
	}
}

// TestValidateBoundsRetryAttempts keeps a mistyped retry.attempts from turning
// one request into a long retry chain: the config rejects both ends of the
// range and accepts the cap.
func TestValidateBoundsRetryAttempts(t *testing.T) {
	tests := []struct {
		name     string
		attempts int
		wantErr  bool
	}{
		{name: "zero", attempts: 0, wantErr: true},
		{name: "negative", attempts: -1, wantErr: true},
		{name: "one", attempts: 1},
		{name: "cap", attempts: MaxRetryAttempts},
		{name: "above cap", attempts: MaxRetryAttempts + 1, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Defaults()
			cfg.Retry.Attempts = tc.attempts
			err := cfg.Validate()
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "retry.attempts") {
					t.Fatalf("Validate() with attempts %d = %v, want an error about retry.attempts", tc.attempts, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() with attempts %d = %v, want no error", tc.attempts, err)
			}
		})
	}
}

// TestValidateUpstreamRejectsUntransportableURLs pins the fail-fast contract for
// the one field that must be reachable: a URL with a scheme the transport cannot
// speak, or with no host at all, is rejected at load time rather than at the
// first request (RESEARCH.md section 7).
func TestValidateUpstreamRejectsUntransportableURLs(t *testing.T) {
	clearEnv(t)
	for _, upstream := range []string{
		"ftp://example.test/v1",
		"example.test/v1",
		"https://",
	} {
		cfg := Defaults()
		cfg.Upstream = upstream
		if err := cfg.Validate(); err == nil {
			t.Errorf("Validate() with upstream %q = nil, want an error", upstream)
		}
	}
}

// TestValidateUpstreamAcceptsHttpAndHttps keeps the rejection from being too
// broad: both schemes the transport speaks are accepted.
func TestValidateUpstreamAcceptsHttpAndHttps(t *testing.T) {
	clearEnv(t)
	for _, upstream := range []string{"http://127.0.0.1:1234/v1", "https://api.example.test/v1"} {
		cfg := Defaults()
		cfg.Upstream = upstream
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate() with upstream %q = %v, want no error", upstream, err)
		}
	}
}

// TestRetryDefaultsSizeTheAbsorbWindow pins the issue #32 defaults: the attempt
// count is the cap, the capped backoff chain sums to minutes, and the total
// absorb budget is the ceiling that keeps slotgate answering inside OpenCode's
// 900 s header timeout.
func TestRetryDefaultsSizeTheAbsorbWindow(t *testing.T) {
	clearEnv(t)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := Retry{Attempts: MaxRetryAttempts, BaseDelayMS: 800, MaxDelayMS: 30000, MaxTotalMS: 300000}
	if got := cfg.Retry; got != want {
		t.Errorf("default retry = %+v, want %+v", got, want)
	}
}

// TestLoadRetryMaxTotal keeps the absorb ceiling configurable: it is read from
// the file, and a negative value is rejected like the other delays.
func TestLoadRetryMaxTotal(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(writeConfig(t, "retry: {max_total_ms: 600000}\n"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got, want := cfg.Retry.MaxTotalMS, 600000; got != want {
		t.Errorf("Retry.MaxTotalMS = %d, want %d", got, want)
	}

	clearEnv(t)
	if _, err := Load(writeConfig(t, "retry: {max_total_ms: -1}\n")); err == nil || !strings.Contains(err.Error(), "retry delays") {
		t.Fatalf("Load with max_total_ms -1 = %v, want an error about retry delays", err)
	}
}
