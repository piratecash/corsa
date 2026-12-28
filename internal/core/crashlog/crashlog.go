// Package crashlog provides structured logging via zerolog, panic recovery,
// and persistent crash logging.
//
// On startup, call Setup() to configure zerolog (console + file output) and
// install a panic handler. When the application panics, the stack trace is
// written to a crash-<timestamp>.log file before the process terminates.
package crashlog

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/appdata"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

const (
	logFileName    = "corsa.log"
	stderrFileName = "stderr.log"
	crashPrefix    = "crash-"
	maxLogSize     = 10 * 1024 * 1024 // shrink at 10 MiB
	shrinkKeepSize = 200 * 1024       // keep the most recent 200 KiB
	keepCrashLogs  = 10               // keep last N crash files

	// envLogFormat selects the corsa.log file format:
	// "console" (default) — the same human-readable format as stdout;
	// "json" — raw zerolog JSON for machine ingestion.
	envLogFormat = "CORSA_LOG_FORMAT"
)

// Setup initialises structured logging via zerolog and installs a deferred
// panic handler. It configures dual output: human-friendly console (stdout)
// + log file (.corsa/corsa.log). The file format follows CORSA_LOG_FORMAT:
// human-readable console format by default, JSON when set to "json".
//
// It returns a cleanup function that should be deferred by the caller
// (typically main). If the log directory cannot be created, Setup falls
// back to console-only logging and does not return an error.
//
// Usage:
//
//	func main() {
//	    cleanup := crashlog.Setup()
//	    defer cleanup()
//	    // ... rest of main
//	}
func Setup() func() {
	// Ensure all goroutine stacks are dumped on runtime fatal errors
	// (concurrent map writes, SIGSEGV, etc.). Without this, the default
	// GOTRACEBACK=single only prints the crashing goroutine.
	debug.SetTraceback("all")

	// Android logs through logcat, not files — see setupLogcat.
	if runtime.GOOS == "android" {
		return setupLogcat()
	}

	// On Windows GUI applications stdout may not exist (invalid handle).
	// Detect this early so we never pass a broken writer to zerolog.
	// A terminal launching the signed macOS build must not receive the raw
	// private event stream. Its separate diagnostic log is allowlisted.
	diagnostics := appdata.DiagnosticDir()
	stdoutAvailable := diagnostics == "" && isWriterUsable(os.Stdout)

	dir := logDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		if stdoutAvailable {
			cw := zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: "15:04:05"}
			log.Logger = zerolog.New(cw).With().Timestamp().Caller().Logger()
		}
		log.Warn().Str("dir", dir).Err(err).Msg("cannot create log directory, falling back to console")
		return func() { recoverAndLog(dir) }
	}

	// Redirect stderr (fd 2) to a file BEFORE anything else so that Go
	// runtime fatal errors are captured even if the terminal is not visible.
	stderrFile := redirectStderr(dir)

	logPath := filepath.Join(dir, logFileName)
	removeLegacyRotatedLogs(dir)
	shrinkLogIfNeeded(logPath)

	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		if stdoutAvailable {
			cw := zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: "15:04:05"}
			log.Logger = zerolog.New(cw).With().Timestamp().Caller().Logger()
		}
		log.Warn().Str("path", logPath).Err(err).Msg("cannot open log file, falling back to console")
		return func() { recoverAndLog(dir) }
	}

	fileFormat := fileLogFormat()
	writer := &logWriter{file: f}
	out := fileWriter(writer, fileFormat)
	if stdoutAvailable {
		cw := zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: "15:04:05"}
		out = io.MultiWriter(cw, out)
	}
	log.Logger = zerolog.New(out).With().Timestamp().Caller().Logger()
	closeDiagnostic := func() {}
	if diagnostics != "" {
		log.Logger, closeDiagnostic = withDiagnostic(log.Logger, diagnostics)
	}

	// Set the global zerolog level from CORSA_LOG_LEVEL env var.
	// Supported values: trace, debug, info, warn (default), error.
	// The default sits at warn so a freshly started daemon does not
	// flood the console with steady-state info chatter (peer-state
	// transitions, announce cycles, push-message delivery) — info
	// volume on a busy node easily reaches several lines per second
	// and drowns out the warn/error events operators actually need.
	// Set CORSA_LOG_LEVEL=info to restore the previous verbosity, or
	// CORSA_LOG_LEVEL=debug / trace to surface routing / delivery
	// tracing during incident diagnosis.
	level := zerolog.WarnLevel
	if envLevel := os.Getenv("CORSA_LOG_LEVEL"); envLevel != "" {
		if parsed, err := zerolog.ParseLevel(envLevel); err == nil {
			level = parsed
		}
	}

	// Emit the one-shot startup banner ("logging initialised", "stderr
	// redirected", "application started") with the gate forced open, then apply
	// the configured steady-state level. These lifecycle events are info-level
	// but must always be recorded — an operator needs the start time and
	// effective level in the log even under the default warn gate.
	//
	// zerolog's global level is process-wide mutable state: a prior Setup() in
	// the same process may have left it at warn, which would suppress the
	// banner on a second call. Rather than rely on the process-start default,
	// drop the gate to Info for the banner and then set the real level. Setup()
	// runs single-threaded during init (before any worker goroutine logs), so
	// the brief permissive window is not observable elsewhere. (Without this,
	// the warn default dropped the banner entirely — TestSetupLogsStartupEvent
	// read an empty corsa.log.)
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	log.Info().Str("path", logPath).Str("configured_level", level.String()).Str("format", string(fileFormat)).Msg("logging initialised")
	if stderrFile != nil {
		log.Info().Str("stderr_path", filepath.Join(dir, stderrFileName)).Msg("stderr redirected to file")
	}
	log.Info().Str("started_at", time.Now().UTC().Format(time.RFC3339)).Msg("application started")

	zerolog.SetGlobalLevel(level)

	stopShrink := writer.startDailyShrink()
	return func() {
		recoverAndLog(dir)
		stopShrink()
		closeDiagnostic()
		_ = f.Close()
		if stderrFile != nil {
			_ = stderrFile.Close()
		}
	}
}

// DeferRecover returns a function suitable for use with defer in any
// goroutine to capture panics into crash-*.log files. Unlike the cleanup
// function returned by Setup() (which is tied to the main goroutine),
// DeferRecover can be deferred in arbitrary goroutines where panics would
// otherwise be lost.
//
// Usage:
//
//	go func() {
//	    defer crashlog.DeferRecover()
//	    // ... work ...
//	}()
func DeferRecover() {
	// recover() MUST be called directly by the deferred function to stop a
	// panicking sequence — calling it from a nested helper (the previous
	// `recoverAndLog(logDir())` form) made recover() return nil, so this
	// guard never actually caught goroutine panics. Calling it directly here
	// also keeps the no-panic hot path allocation-free: logDir() (which walks
	// os.UserHomeDir + filepath.Join on every call) is now only evaluated
	// when a panic is actually in flight, instead of on every deferred
	// return. drainPendingForIdentities and the other s.goBackground closures
	// defer DeferRecover on every fire-and-forget goroutine, so the old form
	// was a multi-million-object alloc_space source under sustained churn.
	r := recover()
	if r == nil {
		return
	}
	logCrashAndRepanic(logDir(), r)
}

// recoverAndLog catches a panic, writes a crash log file, then re-panics
// so the default Go behaviour (print + exit 2) still happens. It must be
// deferred directly (e.g. `defer recoverAndLog(dir)`) for recover() to fire.
// HandlePanicValue writes a crash report for an ALREADY-recovered panic
// value and re-panics. For defers in main functions: recover() only
// stops an unwinding panic when called directly by the deferred
// function, so a nested helper (like the closure returned by Setup)
// sees nil. The correct main-level pattern is:
//
//	defer func() {
//	    if r := recover(); r != nil {
//	        crashlog.HandlePanicValue(r)
//	    }
//	}()
func HandlePanicValue(r any) {
	logCrashAndRepanic(logDir(), r)
}

func recoverAndLog(dir string) {
	r := recover()
	if r == nil {
		return
	}
	logCrashAndRepanic(dir, r)
}

// logCrashAndRepanic writes the crash report for an already-recovered panic
// value and then re-panics. Shared by DeferRecover and recoverAndLog so both
// entry points produce identical crash files; it does not call recover()
// itself — the caller has already done so directly from its deferred frame.
func logCrashAndRepanic(dir string, r any) {
	stack := debug.Stack()
	ts := time.Now().UTC().Format("20060102-150405")
	crashPath := filepath.Join(dir, crashPrefix+ts+".log")

	report := fmt.Sprintf(
		"CRASH at %s\nPanic: %v\n\nStack trace:\n%s\n",
		time.Now().UTC().Format(time.RFC3339Nano),
		r,
		stack,
	)

	// Best-effort write — if this fails we still re-panic.
	if err := os.WriteFile(crashPath, []byte(report), 0o600); err != nil {
		log.Error().Err(err).Msg("failed to write crash file")
	} else {
		log.Info().Str("path", crashPath).Msg("crash report saved")
	}

	log.Error().
		Interface("panic", r).
		Str("stack", string(stack)).
		Msg("CRASH")

	cleanOldCrashLogs(dir)

	// Re-panic so the runtime prints the trace and exits with code 2.
	panic(r)
}

// logFormat is the corsa.log file output format selected via CORSA_LOG_FORMAT.
type logFormat string

const (
	logFormatConsole logFormat = "console"
	logFormatJSON    logFormat = "json"
)

// fileLogFormat reads CORSA_LOG_FORMAT. Anything other than "json"
// (including unset) falls back to the human-readable console format.
func fileLogFormat() logFormat {
	if strings.EqualFold(os.Getenv(envLogFormat), string(logFormatJSON)) {
		return logFormatJSON
	}
	return logFormatConsole
}

// fileWriter wraps the log file according to the selected format. The console
// format carries a date in the timestamp (unlike the stdout writer) because a
// persisted file spans days and "15:04:05" alone is ambiguous there.
func fileWriter(f io.Writer, format logFormat) io.Writer {
	if format == logFormatJSON {
		return f
	}
	return zerolog.ConsoleWriter{Out: f, TimeFormat: "2006-01-02 15:04:05", NoColor: true}
}

// logWriter serializes appends with the entire read/rewrite operation so a
// record written while shrinking cannot be lost to the final truncate.
type logWriter struct {
	mu   sync.Mutex
	file *os.File
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Write(p)
}

func (w *logWriter) shrink() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if info, err := w.file.Stat(); err == nil {
		shrinkLog(w.file.Name(), info)
	}
}

func (w *logWriter) startDailyShrink() func() {
	ticker := time.NewTicker(24 * time.Hour)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				w.shrink()
			case <-stop:
				return
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(stop)
		<-done
	})
}

// removeLegacyRotatedLogs deletes corsa.log.<timestamp> and
// stderr.log.<timestamp> copies produced by the old rename-based rotation.
// Shrink-in-place replaced rotation, so the copies would otherwise sit on
// disk forever. Idempotent; runs on every startup.
func removeLegacyRotatedLogs(dir string) {
	for _, base := range []string{logFileName, stderrFileName} {
		entries, err := filepath.Glob(filepath.Join(dir, base+".*"))
		if err != nil {
			continue
		}
		for _, path := range entries {
			if err := os.Remove(path); err != nil {
				// Use fmt because zerolog is not initialised yet.
				fmt.Fprintf(os.Stderr, "crashlog: remove legacy rotated log %s failed: %v\n", path, err)
			}
		}
	}
}

// shrinkLogIfNeeded checks both log files at startup, before opening for append.
func shrinkLogIfNeeded(path string) {
	if info, err := os.Stat(path); err == nil {
		shrinkLog(path, info)
	}
}

func shrinkLog(path string, expected os.FileInfo) {
	if expected.Size() < maxLogSize || !expected.Mode().IsRegular() {
		return
	}

	// Use a non-append handle for the rewrite. If the path has been replaced
	// since startup, never truncate a different file from the one we log to.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		fmt.Fprintf(os.Stderr, "crashlog: shrink open failed: %v\n", err)
		return
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil || !os.SameFile(expected, info) || info.Size() < maxLogSize {
		return
	}

	tail, err := readLogTail(f, info.Size(), shrinkKeepSize)
	if err != nil {
		fmt.Fprintf(os.Stderr, "crashlog: shrink read failed: %v\n", err)
		return
	}
	if _, err := f.WriteAt(tail, 0); err != nil {
		fmt.Fprintf(os.Stderr, "crashlog: shrink write failed: %v\n", err)
		return
	}
	if err := f.Truncate(int64(len(tail))); err != nil {
		fmt.Fprintf(os.Stderr, "crashlog: shrink truncate failed: %v\n", err)
	}
}

// readLogTail returns the last keep bytes of the file, advanced to the next
// line boundary so the shrunk log does not start with a partial record.
func readLogTail(f *os.File, size, keep int64) ([]byte, error) {
	// Include the preceding byte so a complete first line is kept.
	data := make([]byte, keep+1)
	if _, err := f.ReadAt(data, size-keep-1); err != nil {
		return nil, err
	}
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return data[i+1:], nil
	}
	return data[1:], nil
}

func cleanOldCrashLogs(dir string) {
	entries, err := filepath.Glob(filepath.Join(dir, crashPrefix+"*.log"))
	if err != nil || len(entries) <= keepCrashLogs {
		return
	}

	// filepath.Glob returns sorted results; oldest first because of the
	// timestamp naming scheme (crash-YYYYMMDD-HHMMSS.log).
	toRemove := entries[:len(entries)-keepCrashLogs]
	for _, path := range toRemove {
		_ = os.Remove(path)
	}
}

// isWriterUsable returns true when w is non-nil and can accept at least a
// zero-length write. On Windows GUI apps os.Stdout / os.Stderr are backed by
// invalid handles, so even a 0-byte Write returns an error.
func isWriterUsable(w io.Writer) bool {
	if w == nil {
		return false
	}
	_, err := w.Write(nil)
	return err == nil
}

func logDir() string {
	if d := os.Getenv("CORSA_CHATLOG_DIR"); d != "" {
		return d
	}
	return appdata.DefaultDir()
}
