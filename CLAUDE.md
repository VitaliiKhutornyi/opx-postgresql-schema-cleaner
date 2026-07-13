# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A single-binary Go CLI (`dropschema`, module `dropschema`) that incrementally drops a Postgres schema containing a huge number of tables/indexes (e.g. 155k tables / 2M indexes) where a plain `DROP SCHEMA ... CASCADE` hangs and rolls back because the transaction is too large. Layout: a thin entry point in `cmd/main.go` (`package main`) that just calls `cleaner.Run()`; all logic lives in `internal/cleaner/` (`package cleaner`). There are no tests.

The README is authoritative — read it for the full rationale.

## Commands

```bash
go mod tidy              # first-time / after dependency changes
go build -o drop-schema ./cmd
go vet ./...
gofmt -l .               # list unformatted files
```

There is no test suite. If adding tests, use standard `go test ./...`.

Example run (see README for all flags):

```bash
./drop-schema -host H -port 5432 -user U -dbname DB -schema S \
  -batch-size 500 -chunk-size 100 -workers 3 -log-file drop_schema.log
```

Password resolution order: `-password` flag → `PGPASSWORD` env → interactive no-echo prompt.

## Architecture — the core idea

The whole design exists to keep the drop resumable and to avoid two specific Postgres failures. Understanding the **two-level split** and the **error handling** is the key to this codebase:

- **Batch** (`-batch-size`) = tables dropped in **one transaction**, committed at the end. This bounds transaction size and gives crash-safe progress. `partitionBatches` (worker.go) cuts the table list into batches; each batch is one unit of work handed to a worker.
- **Chunk** (`-chunk-size`) = tables in a **single `DROP TABLE t1, t2, ... CASCADE` statement**, inside a batch's transaction. This is a *separate* knob because it fixes a different error.

Two Postgres errors, handled adaptively in `processBatch` (worker.go) by SQLSTATE:

- **`out of shared memory` (53200/53000/53400)** — the transaction's lock table is full (`max_locks_per_transaction * max_connections`). Locks are held until transaction end, so a savepoint rollback won't free them. Fix: **COMMIT** what's accumulated, open a **new transaction**, and halve `chunkSize`. This is why `chunk-size` is reduced but progress is preserved.
- **`stack depth exceeded` (54001)** — the identifier list in one statement is too long for the parser. Not transaction-size related. Fix: `ROLLBACK TO SAVEPOINT` (transaction and accumulated locks stay) and halve `chunkSize`, retry.
- **`deadlock detected` (40P01)** — rollback to savepoint, sleep 1s, retry.
- **Any other SQLSTATE** — rollback the chunk, mark it `failed` (progress.go), skip it, and continue (so one bad chunk can't hang forever). When there are `failed` tables at the end, the final `DROP SCHEMA` is **deliberately skipped** — the operator must inspect the log and rerun.

Each chunk is wrapped in `SAVEPOINT chunk_sp` so a chunk-level error doesn't abort the whole batch transaction.

## Concurrency model

- `-workers` fixed goroutines (default 2), each pulling batches from a buffered channel; each acquires its own connection from the pgx pool (`MaxConns = workers + 1`, the +1 for listing/advisory/final drop). Parallel `CASCADE` DDL contends on Postgres catalogs, so parallelism is intentionally small and non-adaptive; `-workers > 8` prints a warning (config.go).
- Safety under parallelism comes from `DROP TABLE IF EXISTS`: if one worker's CASCADE already removed a table another worker had planned, the second just no-ops instead of aborting its transaction.
- **Two contexts (run.go):** `baseCtx` (never cancelled) is used for the pool and all worker DB operations so Ctrl+C never tears a transaction apart mid-query. A separate cancellable `ctx` is used *only* by the dispatch select — Ctrl+C stops handing out **new** batches while letting in-flight batches COMMIT. On interrupt the tool exits cleanly and can be rerun with the same args (it re-queries `pg_tables` each run, never relying on prior state).

## Conventions

- Log/user-facing messages and comments are in **English** — match this when editing.
- All identifiers passed into SQL go through `quoteIdent` / `quoteQualified` (identifiers.go, backed by `pgx.Identifier.Sanitize()`). Never interpolate schema/table names into SQL directly.
- `Logger` (logger.go) writes to both stdout and the log file with a timestamp prefix. Use `logger.Printf` for permanent lines and `logger.Status` for the in-place progress line (rewritten on the same stdout line via `\r` on a TTY; the log file always gets full newline-terminated lines). Don't use `fmt`/`log` directly for operational output.
- Progress counters (`Dropped`/`Failed`) are `atomic` because multiple workers update them; the reporter goroutine prints every 3s.
- Config is flag-only with defaults (config.go); `-user`, `-dbname`, `-schema` are required. `chunk-size` is clamped to `≤ batch-size`.
