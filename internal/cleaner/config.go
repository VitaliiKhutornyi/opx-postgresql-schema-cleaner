package cleaner

import (
	"flag"
	"fmt"
	"os"
)

// Config collects all runtime parameters. Nothing is hardcoded —
// everything comes from flags, with sensible defaults.
type Config struct {
	Host     string
	Port     int
	User     string
	Password string
	DBName   string
	Schema   string
	SSLMode  string

	BatchSize int // tables dropped in one transaction (COMMIT afterwards)
	ChunkSize int // tables in a single DROP TABLE statement (parser stack limit)
	Workers   int // number of parallel connections/workers

	LogFile    string
	DropSchema bool // drop the schema itself (CASCADE) once all tables are gone
	AssumeYes  bool
	DryRun     bool
}

func parseFlags() *Config {
	cfg := &Config{}

	flag.StringVar(&cfg.Host, "host", "127.0.0.1", "Postgres host")
	flag.IntVar(&cfg.Port, "port", 5432, "Postgres port")
	flag.StringVar(&cfg.User, "user", "", "Postgres user (required)")
	flag.StringVar(&cfg.Password, "password", "", "Postgres password (otherwise taken from PGPASSWORD or prompted interactively)")
	flag.StringVar(&cfg.DBName, "dbname", "", "Database name (required)")
	flag.StringVar(&cfg.Schema, "schema", "", "Schema to drop (required)")
	flag.StringVar(&cfg.SSLMode, "sslmode", "prefer", "sslmode for the connection (disable/require/prefer/verify-full...)")

	flag.IntVar(&cfg.BatchSize, "batch-size", 500, "Number of tables per transaction (COMMIT after each batch)")
	flag.IntVar(&cfg.ChunkSize, "chunk-size", 100, "Number of tables in a single DROP TABLE statement (lower it on 'stack depth exceeded')")
	flag.IntVar(&cfg.Workers, "workers", 2, "Number of parallel worker connections (keep it small, 2-4; see README)")

	flag.StringVar(&cfg.LogFile, "log-file", "drop_schema.log", "Path to the log file")
	flag.BoolVar(&cfg.DropSchema, "drop-schema", true, "Drop the schema itself (DROP SCHEMA ... CASCADE) after removing all tables")
	flag.BoolVar(&cfg.AssumeYes, "yes", false, "Don't ask for confirmation before starting")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "Only count the tables and exit, drop nothing")

	flag.Parse()

	var missing []string
	if cfg.User == "" {
		missing = append(missing, "-user")
	}
	if cfg.DBName == "" {
		missing = append(missing, "-dbname")
	}
	if cfg.Schema == "" {
		missing = append(missing, "-schema")
	}
	if len(missing) > 0 {
		fmt.Fprintf(os.Stderr, "Missing required flags: %v\n\n", missing)
		flag.Usage()
		os.Exit(1)
	}

	if cfg.ChunkSize > cfg.BatchSize {
		cfg.ChunkSize = cfg.BatchSize
	}
	if cfg.BatchSize < 1 {
		cfg.BatchSize = 1
	}
	if cfg.ChunkSize < 1 {
		cfg.ChunkSize = 1
	}
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.Workers > 8 {
		fmt.Fprintf(os.Stderr, "Warning: -workers=%d — a large number of parallel DDL connections increases the risk of deadlocks/catalog contention without real speedup. 2-4 is recommended.\n", cfg.Workers)
	}

	return cfg
}

// resolvePassword determines the password source: -password flag, then the
// PGPASSWORD env var, then an interactive no-echo prompt.
func resolvePassword(cfg *Config) error {
	if cfg.Password != "" {
		return nil
	}
	if env := os.Getenv("PGPASSWORD"); env != "" {
		cfg.Password = env
		return nil
	}
	pw, err := promptPassword("PostgreSQL password: ")
	if err != nil {
		return err
	}
	cfg.Password = pw
	return nil
}
