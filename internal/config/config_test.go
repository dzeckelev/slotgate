package config

import (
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
