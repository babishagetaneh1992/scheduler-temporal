# Temporal Fintech Scheduler (`temporal-demo`)

A stateless Go Temporal Worker + HTTP Control API service designed to run alongside a separate **Main Fintech App** repository.

Your main fintech app creates/manages Schedules via this service's HTTP API (`:8081`). Temporal durably tracks the schedule and invokes your fintech app's internal endpoints with deterministic `Idempotency-Key` and `X-Scheduled-At` headers.

## Architecture

1. **Temporal Server** (`localhost:7233`, UI at `http://localhost:8233`) — stores schedules, runs, retries, and state.
2. **This Scheduler Repo** (`cmd/server`) — runs the Temporal Worker (`fintech-scheduler` task queue) and exposes the HTTP Control API (`:8081`).
3. **Main Fintech App Repo** (or `cmd/mock-fintech` for local testing) — owns your DB/ledger and exposes internal endpoints (e.g. `POST /internal/billing/run`).

## Quick Start (Local)

### 1. Start Temporal Server
```bash
temporal server start-dev --db-filename temporal.db
```

### 2. Start the Mock Fintech Endpoint (or your separate fintech app)
```bash
go run ./cmd/mock-fintech
```

### 3. Start the Temporal Worker + Control API
```bash
go run ./cmd/server
```

## Example `curl` Commands

### Create a recurring billing schedule (every 10 seconds)
```bash
curl -s -X POST http://localhost:8081/schedules \
  -H "Content-Type: application/json" \
  -d '{
    "schedule_id": "billing-acct-101",
    "workflow_id": "billing-wf-acct-101",
    "every_seconds": 10,
    "overlap_policy": "skip",
    "pause_on_failure": true,
    "trigger_immediately": true,
    "target": {
      "url": "http://localhost:8080/internal/billing/run",
      "method": "POST",
      "body": { "account_id": "acct-101", "plan": "pro-monthly" }
    }
  }'
```

### Check schedule status & next run times
```bash
curl -s http://localhost:8081/schedules/billing-acct-101 | jq
```

### Check mock fintech records (note `idempotency_key` & `scheduled_at`)
```bash
curl -s http://localhost:8080/internal/billing/records | jq
```

### Pause / Unpause / Trigger immediately / Backfill
```bash
# Pause
curl -s -X POST http://localhost:8081/schedules/billing-acct-101/pause \
  -H "Content-Type: application/json" -d '{"note":"maintenance window"}'

# Unpause
curl -s -X POST http://localhost:8081/schedules/billing-acct-101/unpause \
  -H "Content-Type: application/json" -d '{"note":"resumed"}'

# Trigger one run immediately
curl -s -X POST http://localhost:8081/schedules/billing-acct-101/trigger

# Backfill missed runs over a past window
curl -s -X POST http://localhost:8081/schedules/billing-acct-101/backfill \
  -H "Content-Type: application/json" \
  -d '{
    "start": "2026-12-18T12:00:00Z",
    "end":   "2026-12-18T12:01:00Z",
    "overlap_policy": "buffer_all"
  }'
```
