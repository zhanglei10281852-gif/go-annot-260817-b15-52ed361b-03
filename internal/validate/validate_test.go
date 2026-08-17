package validate

import (
	"strings"
	"testing"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/models"
)

func makeBatch(typ models.RecordType, recs []models.Record) models.Batch {
	return models.Batch{
		ID:          "b-test",
		Key:         "test|LINE-A|EQ-1|2026",
		Type:        typ,
		Line:        "LINE-A",
		EquipmentID: "EQ-1",
		BucketStart: time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC),
		Records:     recs,
	}
}

func rulesForMaintenance() map[string]config.Rule {
	return map[string]config.Rule{
		"maintenance": {
			Required: []string{"temperature", "pressure"},
			Ranges: map[string]config.Range{
				"temperature": {Min: 10, Max: 80},
				"pressure":    {Min: 0.5, Max: 5.0},
			},
		},
	}
}

func TestValidateCleanRecord(t *testing.T) {
	v := New(rulesForMaintenance())
	b := makeBatch(models.TypeMaintenance, []models.Record{
		{ID: "r1", Metrics: map[string]float64{"temperature": 25, "pressure": 1.2}},
	})
	res := v.ValidateBatch(b)
	if len(res.Discrepancies) != 0 {
		t.Fatalf("discrepancies = %d, want 0: %+v", len(res.Discrepancies), res.Discrepancies)
	}
}

func TestValidateMissingField(t *testing.T) {
	v := New(rulesForMaintenance())
	b := makeBatch(models.TypeMaintenance, []models.Record{
		{ID: "r1", Metrics: map[string]float64{"temperature": 25}},
	})
	res := v.ValidateBatch(b)
	if len(res.Discrepancies) != 1 {
		t.Fatalf("discrepancies = %d, want 1", len(res.Discrepancies))
	}
	d := res.Discrepancies[0]
	if d.Code != "missing_field" || d.Field != "pressure" {
		t.Fatalf("wrong discrepancy: %+v", d)
	}
	if d.Severity != "error" {
		t.Fatalf("severity = %s, want error", d.Severity)
	}
}

func TestValidateOutOfRange(t *testing.T) {
	v := New(rulesForMaintenance())
	b := makeBatch(models.TypeMaintenance, []models.Record{
		{ID: "r1", Metrics: map[string]float64{"temperature": 200, "pressure": 1.2}},
	})
	res := v.ValidateBatch(b)
	if len(res.Discrepancies) != 1 {
		t.Fatalf("discrepancies = %d, want 1", len(res.Discrepancies))
	}
	d := res.Discrepancies[0]
	if d.Code != "out_of_range" || d.Field != "temperature" {
		t.Fatalf("wrong discrepancy: %+v", d)
	}
	if !strings.Contains(d.Detail, "200") {
		t.Fatalf("detail should contain value: %s", d.Detail)
	}
}

func TestValidateNoRule(t *testing.T) {
	v := New(map[string]config.Rule{})
	b := makeBatch(models.TypeSafety, []models.Record{
		{ID: "r1", Metrics: map[string]float64{"anything": 1}},
	})
	res := v.ValidateBatch(b)
	if len(res.Discrepancies) != 1 {
		t.Fatalf("discrepancies = %d, want 1", len(res.Discrepancies))
	}
	if res.Discrepancies[0].Code != "no_rule" {
		t.Fatalf("code = %s, want no_rule", res.Discrepancies[0].Code)
	}
	if res.Discrepancies[0].Severity != "warning" {
		t.Fatalf("severity = %s, want warning", res.Discrepancies[0].Severity)
	}
}

func TestValidateMultipleFailures(t *testing.T) {
	v := New(rulesForMaintenance())
	b := makeBatch(models.TypeMaintenance, []models.Record{
		{ID: "r1", Metrics: map[string]float64{"temperature": 200, "pressure": 99}},
	})
	res := v.ValidateBatch(b)
	if len(res.Discrepancies) != 2 {
		t.Fatalf("discrepancies = %d, want 2", len(res.Discrepancies))
	}
}
