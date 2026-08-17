package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfigFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadConfig(t *testing.T) {
	cfg := map[string]interface{}{
		"input_dirs":  map[string]string{"maintenance": "./data/maintenance"},
		"output_dir":  "./output",
		"state_dir":   "./state",
		"time_bucket": "30m",
		"rules": map[string]interface{}{
			"maintenance": map[string]interface{}{
				"required": []string{"temperature", "pressure"},
				"ranges": map[string]interface{}{
					"temperature": map[string]float64{"min": 10, "max": 80},
				},
			},
		},
		"workers": 8,
	}
	raw, _ := json.Marshal(cfg)
	path := writeConfigFile(t, "config.json", string(raw))

	got, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.BucketDuration() != 30*time.Minute {
		t.Fatalf("bucket = %v, want 30m", got.BucketDuration())
	}
	if got.Workers != 8 {
		t.Fatalf("workers = %d, want 8", got.Workers)
	}
	r, ok := got.RuleFor("maintenance")
	if !ok {
		t.Fatal("expected maintenance rule")
	}
	if len(r.Required) != 2 {
		t.Fatalf("required = %d, want 2", len(r.Required))
	}
	if r.Ranges["temperature"].Min != 10 {
		t.Fatalf("temp min = %v, want 10", r.Ranges["temperature"].Min)
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	path := writeConfigFile(t, "config.json", `{}`)
	got, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.BucketDuration() != time.Hour {
		t.Fatalf("default bucket = %v, want 1h", got.BucketDuration())
	}
	if got.Workers != 4 {
		t.Fatalf("default workers = %d, want 4", got.Workers)
	}
	if got.OutputDir != "./output" {
		t.Fatalf("default output = %q", got.OutputDir)
	}
	if got.ConsistencyThresholds.VoltageSpread != 0.2 {
		t.Fatalf("default voltage spread = %v", got.ConsistencyThresholds.VoltageSpread)
	}
}

func TestLoadConfigInvalidBucket(t *testing.T) {
	path := writeConfigFile(t, "config.json", `{"time_bucket":"nope"}`)
	_, err := Load(path)
	if err == nil {
		t.Fatal("expected error for invalid time_bucket")
	}
	if !strings.Contains(err.Error(), "time_bucket") {
		t.Fatalf("error should mention time_bucket, got %v", err)
	}
}

func TestLoadConfigMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.json"))
	if err == nil {
		t.Fatal("expected error for missing file")
	}
}
