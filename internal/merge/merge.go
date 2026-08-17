// Package merge groups ingested records into time-bucketed batches keyed by
// production line and equipment, computing per-metric aggregates (count, sum,
// min, max, average). The grouping is deterministic and pure so that re-running
// the merge on the same inputs always yields identical batches.
package merge

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sort"
	"time"

	"batchctl/internal/models"
)

// Merger partitions records into batches aligned to a fixed time bucket.
type Merger struct {
	bucket time.Duration
}

// New creates a Merger aligned to the given bucket duration.
func New(bucket time.Duration) *Merger {
	return &Merger{bucket: bucket}
}

// Group partitions records into groups keyed by a human-readable batch key.
// The key encodes type, line, equipment and the bucket start time.
func (m *Merger) Group(ctx context.Context, records []models.Record) (map[string][]models.Record, error) {
	groups := make(map[string][]models.Record)
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := m.key(rec)
		groups[key] = append(groups[key], rec)
	}
	return groups, nil
}

// Build constructs a single batch from a group of records.
func (m *Merger) Build(key string, recs []models.Record) models.Batch {
	if len(recs) == 0 {
		return models.Batch{ID: batchID(key), Key: key, Aggregates: map[string]models.Aggregate{}}
	}
	sorted := make([]models.Record, len(recs))
	copy(sorted, recs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].Timestamp.Before(sorted[j].Timestamp)
	})
	first := sorted[0]
	start := first.Timestamp.Truncate(m.bucket)
	return models.Batch{
		ID:          batchID(key),
		Key:         key,
		Type:        first.Type,
		Line:        first.Line,
		EquipmentID: first.EquipmentID,
		BucketStart: start,
		BucketEnd:   start.Add(m.bucket),
		Records:     sorted,
		Aggregates:  computeAggregates(sorted),
	}
}

// Merge is a convenience method that groups and builds all batches, returning
// them sorted by ID for stable output.
func (m *Merger) Merge(ctx context.Context, records []models.Record) ([]models.Batch, error) {
	groups, err := m.Group(ctx, records)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	batches := make([]models.Batch, 0, len(keys))
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batches = append(batches, m.Build(k, groups[k]))
	}
	return batches, nil
}

func (m *Merger) key(rec models.Record) string {
	start := rec.Timestamp.Truncate(m.bucket)
	return fmt.Sprintf("%s|%s|%s|%s", rec.Type, rec.Line, rec.EquipmentID, start.Format(time.RFC3339))
}

// batchID derives a filesystem-safe, deterministic hash from the batch key.
func batchID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return fmt.Sprintf("b-%x", sum[:8])
}

func computeAggregates(recs []models.Record) map[string]models.Aggregate {
	sums := map[string]float64{}
	counts := map[string]int{}
	mins := map[string]float64{}
	maxs := map[string]float64{}
	for _, rec := range recs {
		for k, v := range rec.Metrics {
			sums[k] += v
			counts[k]++
			if prev, ok := mins[k]; !ok || v < prev {
				mins[k] = v
			}
			if prev, ok := maxs[k]; !ok || v > prev {
				maxs[k] = v
			}
		}
	}
	agg := make(map[string]models.Aggregate, len(sums))
	for k, sum := range sums {
		c := counts[k]
		agg[k] = models.Aggregate{
			Count: c,
			Sum:   sum,
			Min:   mins[k],
			Max:   maxs[k],
			Avg:   sum / float64(c),
		}
	}
	return agg
}
