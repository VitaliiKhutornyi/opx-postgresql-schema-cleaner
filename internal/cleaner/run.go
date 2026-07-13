package cleaner

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Run is the entry point of the tool: it parses flags, connects, drops the
// schema's tables and (optionally) the schema itself. It returns the process
// exit code.
func Run() int {
	cfg := parseFlags()

	if err := resolvePassword(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 1
	}

	logger, err := newLogger(cfg.LogFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		return 1
	}
	defer logger.Close()

	// Base context without cancellation — used for the pool and service
	// connections, so Ctrl+C never tears a connection apart mid-query.
	baseCtx := context.Background()

	pool, err := newPool(baseCtx, cfg)
	if err != nil {
		logger.Printf("Connection error: %v", err)
		return 1
	}
	defer pool.Close()

	logger.Printf("Connected to %s:%d/%s, schema=%s", cfg.Host, cfg.Port, cfg.DBName, cfg.Schema)

	checkLockCapacity(baseCtx, pool, logger, cfg.BatchSize)

	tables, err := listTables(baseCtx, pool, cfg.Schema)
	if err != nil {
		logger.Printf("Failed to list tables: %v", err)
		return 1
	}

	if len(tables) == 0 {
		logger.Printf("Schema '%s' has no tables.", cfg.Schema)
		if cfg.DropSchema {
			if err := dropSchemaFinal(baseCtx, pool, cfg.Schema); err != nil {
				logger.Printf("Failed to drop schema: %v", err)
				return 1
			}
			logger.Printf("Schema '%s' dropped.", cfg.Schema)
		}
		return 0
	}

	logger.Printf("Schema: %s | Tables: %d | batch-size=%d chunk-size=%d workers=%d",
		cfg.Schema, len(tables), cfg.BatchSize, cfg.ChunkSize, cfg.Workers)

	if cfg.DryRun {
		logger.Printf("Dry-run: exiting without changes.")
		return 0
	}

	if !cfg.AssumeYes {
		if !confirm(fmt.Sprintf("Drop %d tables of schema '%s' on %s/%s? [y/N]: ", len(tables), cfg.Schema, cfg.Host, cfg.DBName)) {
			logger.Printf("Cancelled by user.")
			return 0
		}
	}

	// Context cancelled by Ctrl+C. It is used only by the dispatcher — to stop
	// handing out NEW batches to workers. A batch already handed to a worker is
	// driven to COMMIT in its current transaction (never interrupted mid-way).
	ctx, cancel := context.WithCancel(baseCtx)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		logger.Printf("Stop signal received — finishing current batches, not starting new ones...")
		cancel()
	}()

	batches := partitionBatches(tables, cfg.BatchSize)
	progress := newProgress(len(tables))

	batchCh := make(chan []string, len(batches))
	for _, b := range batches {
		batchCh <- b
	}
	close(batchCh)

	reportDone := make(chan struct{})
	go runReporter(progress, logger, 3*time.Second, reportDone)

	var wg sync.WaitGroup
	interrupted := false
	var interruptedMu sync.Mutex

	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					interruptedMu.Lock()
					interrupted = true
					interruptedMu.Unlock()
					return
				case batch, ok := <-batchCh:
					if !ok {
						return
					}
					if err := processBatch(baseCtx, pool, logger, progress, cfg.Schema, batch, cfg.ChunkSize); err != nil {
						logger.Printf("worker %d: batch of %d tables failed: %v", workerID, len(batch), err)
						progress.AddFailed(len(batch))
					}
				}
			}
		}(w)
	}

	wg.Wait()
	close(reportDone)
	time.Sleep(50 * time.Millisecond) // let the reporter print the final line

	interruptedMu.Lock()
	wasInterrupted := interrupted
	interruptedMu.Unlock()

	if wasInterrupted {
		logger.Printf("Stopped by user. Progress saved (all committed batches applied). "+
			"Rerun with the same parameters — the tool will continue with the remaining tables of schema '%s'.", cfg.Schema)
		return 0
	}

	if progress.Failed > 0 {
		logger.Printf("Finished with errors: %d tables could not be dropped (see the log above). The schema will NOT be dropped automatically — inspect the log and rerun.", progress.Failed)
		return 1
	}

	if cfg.DropSchema {
		logger.Printf("All tables dropped. Dropping the schema itself...")
		if err := dropSchemaFinal(baseCtx, pool, cfg.Schema); err != nil {
			logger.Printf("Failed to drop schema '%s': %v", cfg.Schema, err)
			return 1
		}
		logger.Printf("Schema '%s' dropped. Done.", cfg.Schema)
	} else {
		logger.Printf("All tables dropped (-drop-schema=false, leaving the schema itself). Done.")
	}
	return 0
}

func confirm(prompt string) bool {
	fmt.Fprint(os.Stderr, prompt)
	reader := bufio.NewReader(os.Stdin)
	line, _ := reader.ReadString('\n')
	line = trimNewline(line)
	return line == "y" || line == "Y" || line == "yes"
}

func trimNewline(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}
