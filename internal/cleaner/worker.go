package cleaner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SQLSTATE codes we handle explicitly. Any other code is fatal for the chunk.
const (
	sqlstateStackDepthExceeded    = "54001" // program_limit_exceeded: identifier list in one DROP TABLE is too long
	sqlstateOutOfMemory           = "53200" // insufficient_resources: usually "out of shared memory" (lock table)
	sqlstateInsufficientResources = "53000"
	sqlstateConfigLimitExceeded   = "53400"
	sqlstateDeadlockDetected      = "40P01"
)

// processBatch drops one batch of tables in a single transaction (COMMIT at the
// end), splitting it into chunks of chunkSize tables per DROP TABLE statement.
// On errors it adapts chunkSize, or commits early and continues in a new
// transaction — depending on the error type.
func processBatch(
	ctx context.Context,
	pool *pgxpool.Pool,
	logger *Logger,
	progress *Progress,
	schema string,
	tables []string,
	initialChunkSize int,
) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire conn: %w", err)
	}
	defer conn.Release()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	txOpen := true
	defer func() {
		if txOpen {
			_ = tx.Rollback(ctx)
		}
	}()

	remaining := tables
	chunkSize := initialChunkSize
	if chunkSize < 1 {
		chunkSize = 1
	}

	// Deadlock retries are counted per chunk: the counter resets as soon as
	// remaining advances (success/skip), i.e. we moved on to another chunk.
	const maxDeadlockRetries = 10
	deadlockRetries := 0
	lastRemaining := len(remaining)

	for len(remaining) > 0 {
		if len(remaining) != lastRemaining {
			deadlockRetries = 0
			lastRemaining = len(remaining)
		}

		n := chunkSize
		if n > len(remaining) {
			n = len(remaining)
		}
		chunk := remaining[:n]

		_, spErr := tx.Exec(ctx, "SAVEPOINT chunk_sp")
		if spErr != nil {
			return fmt.Errorf("savepoint: %w", spErr)
		}

		sql := buildDropSQL(schema, chunk)
		_, execErr := tx.Exec(ctx, sql)

		if execErr == nil {
			_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT chunk_sp")
			progress.AddDropped(len(chunk))
			remaining = remaining[n:]
			continue
		}

		var pgErr *pgconn.PgError
		if !errors.As(execErr, &pgErr) {
			return fmt.Errorf("drop chunk (%d tables) unknown error: %w", len(chunk), execErr)
		}

		switch pgErr.Code {
		case sqlstateStackDepthExceeded:
			// Identifier list in one statement is too long. Roll back to the
			// savepoint (transaction and already-held locks survive) and shrink
			// the chunk length.
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT chunk_sp")
			if chunkSize <= 1 {
				// Nothing to shrink: even a single DROP TABLE won't fit the parser.
				// Skip the table as failed to avoid an infinite loop.
				logger.Printf("stack depth exceeded on single table %s — skipping (chunk-size already 1)", chunk[0])
				progress.AddFailed(len(chunk))
				remaining = remaining[n:]
				continue
			}
			newSize := chunkSize / 2
			if newSize < 1 {
				newSize = 1
			}
			logger.Printf("stack depth exceeded on chunk of %d tables, reducing chunk-size %d -> %d and retrying", len(chunk), chunkSize, newSize)
			chunkSize = newSize
			continue

		case sqlstateOutOfMemory, sqlstateInsufficientResources, sqlstateConfigLimitExceeded:
			// The transaction's lock table is full. Locks are held until the
			// transaction ends, so rollback-to-savepoint won't free them — we
			// must commit what has already been dropped in this transaction and
			// continue in a new transaction with a smaller chunk-size.
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT chunk_sp")
			if err := tx.Commit(ctx); err != nil {
				txOpen = false
				return fmt.Errorf("commit after out-of-memory: %w", err)
			}
			txOpen = false

			// Locks are held until end of transaction, so we must continue in a new tx.
			newTx, err := conn.Begin(ctx)
			if err != nil {
				return fmt.Errorf("begin new tx after out-of-memory: %w", err)
			}
			tx = newTx
			txOpen = true

			if chunkSize <= 1 {
				// Even a single table with all its dependencies won't fit the
				// transaction's lock table — there's nothing left to shrink. Skip
				// it as failed, otherwise we'd loop commit/begin forever on the
				// same chunk.
				logger.Printf("out of shared memory (SQLSTATE %s) on single table %s — skipping "+
					"(increase max_locks_per_transaction on the server)", pgErr.Code, chunk[0])
				progress.AddFailed(len(chunk))
				remaining = remaining[n:]
				continue
			}

			newSize := chunkSize / 2
			if newSize < 1 {
				newSize = 1
			}
			logger.Printf("out of shared memory (SQLSTATE %s) — committed accumulated work, opening a new transaction, reducing chunk-size %d -> %d", pgErr.Code, chunkSize, newSize)
			chunkSize = newSize
			continue

		case sqlstateDeadlockDetected:
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT chunk_sp")
			deadlockRetries++
			if deadlockRetries > maxDeadlockRetries {
				logger.Printf("deadlock detected on chunk of %d tables — retry limit exceeded (%d), skipping chunk", len(chunk), maxDeadlockRetries)
				progress.AddFailed(len(chunk))
				remaining = remaining[n:]
				continue
			}
			logger.Printf("deadlock detected on chunk of %d tables, waiting 1s and retrying (%d/%d)", len(chunk), deadlockRetries, maxDeadlockRetries)
			time.Sleep(time.Second)
			continue

		default:
			// Unknown/unexpected error — roll back the chunk and skip it so we
			// never hang forever on the same batch. Counted as failed.
			_, _ = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT chunk_sp")
			logger.Printf("error on chunk of %d tables (SQLSTATE %s): %s — skipping chunk", len(chunk), pgErr.Code, pgErr.Message)
			progress.AddFailed(len(chunk))
			remaining = remaining[n:]
			continue
		}
	}

	if err := tx.Commit(ctx); err != nil {
		txOpen = false
		return fmt.Errorf("commit batch: %w", err)
	}
	txOpen = false
	return nil
}

func buildDropSQL(schema string, tables []string) string {
	parts := make([]string, len(tables))
	for i, t := range tables {
		parts[i] = quoteQualified(schema, t)
	}
	return fmt.Sprintf("DROP TABLE IF EXISTS %s CASCADE", strings.Join(parts, ", "))
}

// partitionBatches splits the table list into fixed-size batches.
func partitionBatches(tables []string, batchSize int) [][]string {
	var batches [][]string
	for i := 0; i < len(tables); i += batchSize {
		end := i + batchSize
		if end > len(tables) {
			end = len(tables)
		}
		batches = append(batches, tables[i:end])
	}
	return batches
}
