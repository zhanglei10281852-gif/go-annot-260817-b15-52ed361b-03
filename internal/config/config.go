// Package config loads and validates the JSON configuration that drives a
// batchctl run. The configuration maps input directories to record types,
// declares validation rules (required metrics and numeric ranges) and defines
// the metrics used by the report generator for energy, labour and consistency
// calculations.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Range defines an inclusive [Min, Max] numeric interval for validation.
type Range struct {
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// Rule defines validation expectations for a single record type.
type Rule struct {
	Required []string         `json:"required"`
	Ranges   map[string]Range `json:"ranges"`
}

// ReportMetrics maps logical report concepts to metric keys.
type ReportMetrics struct {
	Energy      string   `json:"energy"`
	Labor       string   `json:"labor"`
	Consistency []string `json:"consistency"`
}

// ConsistencyThresholds define pass/fail spread limits for the consistency
// certificate emitted for quality batches.
type ConsistencyThresholds struct {
	VoltageSpread  float64 `json:"voltage_spread"`
	CapacitySpread float64 `json:"capacity_spread"`
}

// Config is the top-level configuration loaded from disk.
type Config struct {
	InputDirs             map[string]string     `json:"input_dirs"`
	OutputDir             string                `json:"output_dir"`
	StateDir              string                `json:"state_dir"`
	TimeBucket            string                `json:"time_bucket"`
	Rules                 map[string]Rule       `json:"rules"`
	ReportMetrics         ReportMetrics         `json:"report_metrics"`
	ConsistencyThresholds ConsistencyThresholds `json:"consistency_thresholds"`
	Workers               int                   `json:"workers"`

	bucketDuration time.Duration `json:"-"`
}

// Load reads, applies defaults to and validates a JSON configuration file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	var c Config
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.TimeBucket == "" {
		c.TimeBucket = "1h"
	}
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.OutputDir == "" {
		c.OutputDir = "./output"
	}
	if c.StateDir == "" {
		c.StateDir = "./state"
	}
	if c.InputDirs == nil {
		c.InputDirs = map[string]string{}
	}
	if c.Rules == nil {
		c.Rules = map[string]Rule{}
	}
	if len(c.ReportMetrics.Consistency) == 0 {
		c.ReportMetrics.Consistency = []string{"voltage", "capacity"}
	}
	if c.ConsistencyThresholds.VoltageSpread == 0 {
		c.ConsistencyThresholds.VoltageSpread = 0.2
	}
	if c.ConsistencyThresholds.CapacitySpread == 0 {
		c.ConsistencyThresholds.CapacitySpread = 50
	}
}

func (c *Config) validate() error {
	d, err := time.ParseDuration(c.TimeBucket)
	if err != nil {
		return fmt.Errorf("invalid time_bucket %q: %w", c.TimeBucket, err)
	}
	if d <= 0 {
		return fmt.Errorf("time_bucket must be positive, got %v", d)
	}
	c.bucketDuration = d
	return nil
}

// BucketDuration returns the parsed time-bucket duration. If the config was
// constructed directly (without Load), the value is parsed on demand.
func (c *Config) BucketDuration() time.Duration {
	if c.bucketDuration == 0 && c.TimeBucket != "" {
		if d, err := time.ParseDuration(c.TimeBucket); err == nil && d > 0 {
			return d
		}
	}
	return c.bucketDuration
}

// RuleFor returns the validation rule for a record type, or false if none is
// configured.
func (c *Config) RuleFor(typeName string) (Rule, bool) {
	r, ok := c.Rules[typeName]
	return r, ok
}
