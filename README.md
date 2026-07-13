# drop-schema-go

A utility for incrementally dropping a schema with a huge number of
tables/indexes (155k tables / 2M indexes and similar sizes), where a plain
`DROP SCHEMA ... CASCADE` hangs and rolls back because the transaction is too
large.

## The idea

- The schema is split into **batches** (`-batch-size`) — the tables of one
  batch are dropped in a single transaction with a `COMMIT` at the end. This
  yields progress that isn't lost on an interruption.
- Within a batch the tables are further split into **chunks** (`-chunk-size`) —
  the number of tables in one `DROP TABLE t1, t2, ... CASCADE` statement. This
  is a separate knob because it cures a different problem (see below).
- Several batches are processed in parallel by a fixed number of workers
  (`-workers`), each with its own connection. `DROP TABLE IF EXISTS` makes this
  safe: if one worker's CASCADE has already taken out a table that was planned
  in another worker's batch, the second worker simply won't find it and moves
  on — the transaction is not aborted.

## batch-size vs chunk-size — why two parameters

They cure two different Postgres errors:

- **`out of shared memory`** — you hit
  `max_locks_per_transaction * (max_connections + max_prepared_transactions)`.
  Every table being dropped holds an AccessExclusiveLock on itself and all
  dependent objects (indexes, constraints, sequences) **until the end of the
  transaction**. The fix is either to increase `max_locks_per_transaction` on
  the server (requires a Postgres restart — the proper root-cause fix), or to
  lower `-batch-size` (how much is dropped before a `COMMIT`). On this error the
  tool commits the accumulated work itself and continues in a new transaction
  with a reduced chunk-size — no progress is lost.

- **`stack depth exceeded`** — the identifier list in a single SQL statement is
  too long (recursive parsing in the parser). Not related to transaction size.
  The fix is to lower `-chunk-size` — the length of the list in one
  `DROP TABLE`. The transaction is not committed here; `SAVEPOINT` /
  `ROLLBACK TO SAVEPOINT` are used instead.

The utility handles both errors automatically and adaptively lowers the
relevant parameter when they occur. If it can't shrink any further (chunk-size
already 1) and the error persists on a single table, that table is logged and
skipped as `failed` rather than looping forever.

## Concurrency — deliberately limited

Parallel DDL with `CASCADE` over the same dependency tree can cause deadlocks
between sessions and extra contention on Postgres catalogs (`pg_depend`,
`pg_class`, `pg_constraint`) — client-side parallelism is almost never the
bottleneck for DDL; the real limit is disk/WAL/catalogs on the server. So
`-workers` is a small **fixed** number (default 2), not scaled dynamically.
With `-workers` > 8 the utility prints a warning.

## Build

Requires Go 1.22+ and internet access (to download modules on the first build).

```bash
cd drop-schema-go
go mod tidy   # pulls dependency versions if go.mod is incomplete
go build -o drop-schema ./cmd
```

## Run

```bash
./drop-schema \
  -host db.example.com \
  -port 5432 \
  -user myuser \
  -dbname mydb \
  -schema old_schema \
  -batch-size 500 \
  -chunk-size 100 \
  -workers 3 \
  -log-file drop_schema.log
```

Password:
1. `-password ...` (not recommended — visible in shell history / `ps`);
2. the `PGPASSWORD` environment variable;
3. if nothing is set — an interactive prompt with no echo to the terminal.

## Flags

| Flag | Default | Description |
|---|---|---|
| `-host` | 127.0.0.1 | Postgres host |
| `-port` | 5432 | port |
| `-user` | — (required) | user |
| `-password` | — | password (otherwise `PGPASSWORD` or a prompt) |
| `-dbname` | — (required) | database name |
| `-schema` | — (required) | schema to drop |
| `-sslmode` | prefer | disable/require/prefer/verify-full... |
| `-batch-size` | 500 | tables per transaction (COMMIT afterwards) |
| `-chunk-size` | 100 | tables in one `DROP TABLE` |
| `-workers` | 2 | parallel connections |
| `-log-file` | drop_schema.log | path to the log file |
| `-drop-schema` | true | drop the schema itself after the tables |
| `-yes` | false | don't ask for confirmation |
| `-dry-run` | false | only count the tables and exit |

## Progress output

While running, the tool prints a progress line (tables dropped, percentage,
failed count, rate, ETA) that is **rewritten in place** on a single terminal
line, so it doesn't scroll the terminal. The log file, however, receives full
newline-terminated lines for every message, so the persisted log keeps a
complete history. When stdout is not a terminal (piped to a file or CI), the
progress line falls back to normal newline-terminated lines.

## Ctrl+C

On `SIGINT`/`SIGTERM` the utility stops handing out new batches to the workers,
but lets the **already started** transactions commit normally (it doesn't tear
them apart mid-way). After the current batches finish it exits with a message
that you can rerun with the same parameters — the schema's remaining tables are
picked up automatically (the utility re-queries the current table list from
`pg_tables` each run rather than relying on prior state).

## What to do if there are `failed` tables after completion

If some chunks failed with an unknown error (not out-of-memory / stack-depth /
deadlock), they are logged and skipped so the run doesn't hang forever, and in
that case the final `DROP SCHEMA` is **not performed automatically** — inspect
the log, figure out the cause (e.g. access permissions, or a table in use by an
active session) and rerun.

## Server settings tip

On startup the utility reads `max_locks_per_transaction` and `max_connections`
and prints a warning if the chosen `-batch-size` is close to the lock-table
limit. If a maintenance window allows it, increasing
`max_locks_per_transaction` on the server (with a Postgres restart) is more
reliable than tuning a small `-batch-size`.
