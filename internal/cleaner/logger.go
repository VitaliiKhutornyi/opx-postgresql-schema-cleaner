package cleaner

import (
	"fmt"
	"os"
	"sync"
	"time"

	"golang.org/x/term"
)

// Logger writes to both stdout and the log file with a timestamp prefix.
//
// There are two kinds of output:
//   - Printf  — a regular, permanent log line (info, warnings, errors).
//   - Status  — a progress line that is rewritten in place on the same stdout
//     line (via carriage return), so progress doesn't scroll the terminal.
//
// The log file always receives full newline-terminated lines for both kinds,
// so the persisted log keeps a complete history. On a non-TTY stdout (piped to
// a file or CI) Status falls back to normal newline-terminated lines.
type Logger struct {
	mu       sync.Mutex
	f        *os.File
	isTTY    bool
	statusOn bool // whether an in-place status line is currently shown on stdout
}

func newLogger(path string) (*Logger, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file %s: %w", path, err)
	}
	return &Logger{
		f:     f,
		isTTY: term.IsTerminal(int(os.Stdout.Fd())),
	}, nil
}

func (lg *Logger) format(msg string, args []interface{}) string {
	ts := time.Now().Format("2006-01-02 15:04:05")
	return "[" + ts + "] " + fmt.Sprintf(msg, args...)
}

// Printf writes a permanent log line to both the log file and stdout. If an
// in-place status line is currently shown on stdout, it is cleared first so the
// message is not garbled.
func (lg *Logger) Printf(format string, args ...interface{}) {
	line := lg.format(format, args)

	lg.mu.Lock()
	defer lg.mu.Unlock()

	fmt.Fprintln(lg.f, line)

	if lg.isTTY && lg.statusOn {
		fmt.Fprint(os.Stdout, "\r\033[K") // return to line start, clear to end of line
		lg.statusOn = false
	}
	fmt.Fprintln(os.Stdout, line)
}

// Status renders a progress line. On a TTY it overwrites the same stdout line
// in place (carriage return, no newline); otherwise it falls back to a normal
// line. The log file always receives a full newline-terminated line.
func (lg *Logger) Status(format string, args ...interface{}) {
	line := lg.format(format, args)

	lg.mu.Lock()
	defer lg.mu.Unlock()

	fmt.Fprintln(lg.f, line)

	if lg.isTTY {
		fmt.Fprint(os.Stdout, "\r\033[K"+line)
		lg.statusOn = true
	} else {
		fmt.Fprintln(os.Stdout, line)
	}
}

func (lg *Logger) Close() {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	if lg.isTTY && lg.statusOn {
		fmt.Fprintln(os.Stdout) // terminate the dangling status line
		lg.statusOn = false
	}
	if lg.f != nil {
		_ = lg.f.Close()
	}
}
