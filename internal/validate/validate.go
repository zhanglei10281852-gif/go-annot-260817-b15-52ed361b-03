// Package validate checks merged batches against configurable rules. For every
// record it verifies that required metrics are present and that numeric values
// fall within declared ranges. Failures are returned as
// [models.Discrepancy] entries that feed the exception ledger.
package validate

import (
	"fmt"

	"batchctl/internal/config"
	"batchctl/internal/models"
)

// Validator applies a set of per-type rules to batches.
type Validator struct {
	rules map[string]config.Rule
}

// New creates a Validator from the configured rule set.
func New(rules map[string]config.Rule) *Validator {
	return &Validator{rules: rules}
}

// Result holds the discrepancies produced for a single batch.
type Result struct {
	Discrepancies []models.Discrepancy
}

// ValidateBatch checks every record in the batch against the rule for its type.
// Batches whose type has no configured rule produce a single warning so the gap
// is visible in the ledger.
func (v *Validator) ValidateBatch(batch models.Batch) Result {
	var res Result
	rule, ok := v.rules[string(batch.Type)]
	if !ok {
		res.Discrepancies = append(res.Discrepancies, models.Discrepancy{
			BatchID:     batch.ID,
			RecordID:    "",
			Type:        batch.Type,
			Line:        batch.Line,
			EquipmentID: batch.EquipmentID,
			Severity:    "warning",
			Code:        "no_rule",
			Field:       "",
			Detail:      fmt.Sprintf("no validation rule configured for type %q", batch.Type),
			Timestamp:   batch.BucketStart,
		})
		return res
	}
	for _, rec := range batch.Records {
		v.validateRecord(&res, batch, rec, rule)
	}
	return res
}

func (v *Validator) validateRecord(res *Result, batch models.Batch, rec models.Record, rule config.Rule) {
	for _, field := range rule.Required {
		val, ok := rec.Metrics[field]
		if !ok {
			res.Discrepancies = append(res.Discrepancies, models.Discrepancy{
				BatchID:     batch.ID,
				RecordID:    rec.ID,
				Type:        rec.Type,
				Line:        rec.Line,
				EquipmentID: rec.EquipmentID,
				Severity:    "error",
				Code:        "missing_field",
				Field:       field,
				Detail:      fmt.Sprintf("required metric %q is absent", field),
				Timestamp:   rec.Timestamp,
				SourceFile:  rec.SourceFile,
			})
			continue
		}
		if r, hasRange := rule.Ranges[field]; hasRange {
			if val < r.Min || val > r.Max {
				res.Discrepancies = append(res.Discrepancies, models.Discrepancy{
					BatchID:     batch.ID,
					RecordID:    rec.ID,
					Type:        rec.Type,
					Line:        rec.Line,
					EquipmentID: rec.EquipmentID,
					Severity:    "error",
					Code:        "out_of_range",
					Field:       field,
					Detail:      fmt.Sprintf("value %.4g outside [%.4g, %.4g]", val, r.Min, r.Max),
					Timestamp:   rec.Timestamp,
					SourceFile:  rec.SourceFile,
				})
			}
		}
	}
}

// MergeResults concatenates discrepancy slices from multiple batch results.
func MergeResults(results []Result) []models.Discrepancy {
	var out []models.Discrepancy
	for _, r := range results {
		out = append(out, r.Discrepancies...)
	}
	return out
}
