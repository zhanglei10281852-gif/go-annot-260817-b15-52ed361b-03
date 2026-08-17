# batchctl — Battery Factory Batch Processing Tool

A local command-line automation tool for daily batch processing of battery-factory
records (device maintenance, safety inspection, incoming-material quality
inspection). It reads JSON records from configured input directories, merges them
by production line, equipment and time bucket, validates required fields and
numeric ranges, then emits traceable batch reports, battery consistency
certificates, energy/labour summaries and an exception ledger.

The pipeline is **idempotent** (resumable after a crash), supports a **dry-run**
preview mode, can be **re-run by date range or production line**, collects
partial failures into the summary rather than aborting, and handles graceful
cancellation via `SIGINT`/`SIGTERM`.

## Pipeline

```
ingest  →  merge  →  validate  →  report
  │          │          │            │
  │          │          │            └─ batch reports + consistency certificates
  │          │          │               exception ledger + run summary
  │          │          └─ discrepancies (missing fields / out-of-range values)
  │          └─ group by line + equipment + time bucket, compute aggregates
  └─ read JSON records from input dirs, filter by date/line
```

A persistent state store tracks three stages per batch — **merged**,
**validated**, **reported** — so that a resumed run skips already-completed work
without re-doing it.

## Project layout

```
cmd/batchctl/        CLI entry point (subcommands: run, state)
internal/config/     JSON configuration loading and validation
internal/models/     shared domain types (Record, Batch, Discrepancy, …)
internal/ingest/     directory walking and JSON record parsing
internal/merge/      time-bucket grouping and per-metric aggregation
internal/validate/   required-field and numeric-range rule checks
internal/state/      concurrency-safe, file-backed idempotent state store
internal/report/     batch reports, certificates, ledger and summary writer
internal/orchestrator/  pipeline coordinator (dry-run, resume, force, cancel)
```

## Prerequisites

- Go 1.26
- (optional) Docker / Buildx for containerised runs

## Configuration

Copy `config.example.json` and adjust paths and rules. Key fields:

| Field | Description |
|---|---|
| `input_dirs` | Maps record type → directory of JSON record files |
| `output_dir` | Where reports, ledger and summary are written |
| `state_dir` | Where idempotent state and cached batches are stored |
| `time_bucket` | Bucket duration for merging (e.g. `1h`, `30m`) |
| `rules` | Per-type required metrics and `[min, max]` ranges |
| `report_metrics` | Metric keys for energy, labour and consistency reports |
| `consistency_thresholds` | Max voltage/capacity spread for certificate pass |
| `workers` | Concurrent batch-processing workers (default 4) |

### Input record format

Each `.json` file is either a single object or an array of objects:

```json
{
  "id": "MNT-20260817-001",
  "type": "maintenance",
  "line": "LINE-A",
  "equipment_id": "EQ-001",
  "timestamp": "2026-08-17T08:30:00Z",
  "metrics": {
    "temperature": 25.5,
    "pressure": 1.2,
    "duration_min": 45,
    "energy_kwh": 5.2
  }
}
```

### Output artifacts

```
output/
├── summary.json                 overall run summary
├── exception_ledger.json        all discrepancies across batches
└── batches/
    └── <batch-id>/
        ├── report.json          per-batch report with aggregates
        └── certificate.json     consistency certificate (quality batches only)
state/
├── pipeline_state.json          per-batch stage tracking
├── merged/<batch-id>.json       cached merge results
└── validated/<batch-id>.json    cached validation results
```

## Usage

### Build and run locally

```bash
go build -o batchctl ./cmd/batchctl
cp config.example.json config.json
# create data directories with JSON records, then:
./batchctl run --config config.json
```

### Preview before formal execution (dry-run)

```bash
./batchctl run --config config.json --dry-run
```

Dry-run computes everything in memory, prints a preview and writes **no** files
or state changes.

### Re-run by date range or production line

```bash
./batchctl run --config config.json --from 2026-08-17 --to 2026-08-18
./batchctl run --config config.json --line LINE-A --force
```

`--force` re-validates and re-reports matching batches even if they are already
marked reported. Without `--force`, already-reported batches are skipped
(idempotent resume).

### Inspect persisted state

```bash
./batchctl state --config config.json
```

### Full command reference

```
batchctl run  --config PATH [--from DATE] [--to DATE] [--line LINE]
              [--dry-run] [--force] [--workers N]
batchctl state --config PATH
```

## Testing

```bash
go test -timeout=120s -count=1 ./...
```

Tests cover: normal full-run path, dry-run, resume/idempotency, force re-run,
validation discrepancies, cancelled context, partial ingest failures, empty
input, date/line filters, concurrent state access, and all unit-level merge,
validate, state and report behaviours — with no external service dependencies.

## Docker

The Dockerfile uses a pinned `golang:1.26` build image (never `latest`) and a
minimal `alpine:3.20` runtime containing only the static binary. It supports
multi-platform builds for `amd64` and `arm64`.

### Build

```bash
docker build -t batchctl .
```

Multi-arch build (requires buildx):

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t batchctl .
```

### Run

```bash
docker run --rm \
  -v "$(pwd)/config.json:/work/config.json:ro" \
  -v "$(pwd)/data:/work/data:ro" \
  -v "$(pwd)/output:/work/output" \
  -v "$(pwd)/state:/work/state" \
  batchctl run --config /work/config.json
```

Dry-run inside the container:

```bash
docker run --rm \
  -v "$(pwd)/config.json:/work/config.json:ro" \
  -v "$(pwd)/data:/work/data:ro" \
  batchctl run --config /work/config.json --dry-run
```

The tool is a CLI (not a service), so no ports are exposed.
