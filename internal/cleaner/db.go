package cleaner

import (
	"context"
	"fmt"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
)

func buildConnString(cfg *Config) string {
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host:   fmt.Sprintf("%s:%d", cfg.Host, cfg.Port),
		Path:   "/" + cfg.DBName,
	}
	q := u.Query()
	q.Set("sslmode", cfg.SSLMode)
	u.RawQuery = q.Encode()
	return u.String()
}

func newPool(ctx context.Context, cfg *Config) (*pgxpool.Pool, error) {
	connStr := buildConnString(cfg)
	poolCfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("invalid connection string: %w", err)
	}
	// +1 over the worker count — for service queries (listing, advisory, final DROP SCHEMA).
	poolCfg.MaxConns = int32(cfg.Workers + 1)

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to connect to the database: %w", err)
	}
	return pool, nil
}

// listTables returns the names of all tables in the schema, sorted for determinism.
func listTables(ctx context.Context, pool *pgxpool.Pool, schema string) ([]string, error) {
	rows, err := pool.Query(ctx, `
		SELECT tablename
		FROM pg_tables
		WHERE schemaname = $1
		ORDER BY tablename
	`, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, rows.Err()
}

// checkLockCapacity emits an advisory warning: how many objects a single
// transaction can actually lock, and whether that is enough for the chosen
// batch-size. It does not block the run — it only warns, because the number of
// dependent objects (indexes/constraints/sequences) per table can't be
// predicted precisely.
func checkLockCapacity(ctx context.Context, pool *pgxpool.Pool, logger *Logger, batchSize int) {
	// SHOW/current_setting return the value as text, so we read a string and
	// parse it ourselves — scanning a text column straight into int fails in pgx.
	var maxLocksStr, maxConnsStr string
	if err := pool.QueryRow(ctx, `SHOW max_locks_per_transaction`).Scan(&maxLocksStr); err != nil {
		logger.Printf("failed to read max_locks_per_transaction: %v", err)
		return
	}
	if err := pool.QueryRow(ctx, `SHOW max_connections`).Scan(&maxConnsStr); err != nil {
		logger.Printf("failed to read max_connections: %v", err)
		return
	}
	maxLocks, err := strconv.Atoi(maxLocksStr)
	if err != nil {
		logger.Printf("failed to parse max_locks_per_transaction=%q: %v", maxLocksStr, err)
		return
	}
	maxConns, err := strconv.Atoi(maxConnsStr)
	if err != nil {
		logger.Printf("failed to parse max_connections=%q: %v", maxConnsStr, err)
		return
	}
	totalLockSlots := maxLocks * maxConns
	logger.Printf("max_locks_per_transaction=%d, max_connections=%d (lock-table limit ~%d objects)", maxLocks, maxConns, totalLockSlots)
	// Rough estimate: a single table may account for several locks (the table
	// itself + indexes + constraints + sequences + cascaded objects). If
	// batchSize * 3 approaches totalLockSlots, we warn.
	estimate := batchSize * 3
	if estimate > totalLockSlots/2 {
		logger.Printf("WARNING: with batch-size=%d there is a risk of 'out of shared memory' (lock limit is close). "+
			"Consider increasing max_locks_per_transaction on the server (requires restart) or lowering -batch-size.", batchSize)
	}
}

func dropSchemaFinal(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	sql := fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, quoteIdent(schema))
	_, err := pool.Exec(ctx, sql)
	return err
}
