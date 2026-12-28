//go:build !ios

package crashlog

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestTerminalLogOnlyApprovedEvents(t *testing.T) {
	dir := t.TempDir()
	var private bytes.Buffer
	old := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.TraceLevel)
	defer zerolog.SetGlobalLevel(old)
	logger, closeLog := withDiagnostic(zerolog.New(&private), dir)
	logger.Info().Str("secret", "hidden").Msg("application started")
	logger.Info().Msg("hidden message body")
	logger.Error().Err(errors.New("hidden cause")).Msg("hidden message")
	logger.Error().Str("stack", "hidden trace").Msg("CRASH")
	closeLog()
	if !strings.Contains(private.String(), "hidden cause") {
		t.Fatal("private details lost")
	}
	path := filepath.Join(dir, logFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("hidden")) || bytes.Count(data, []byte("\n")) != 3 ||
		!bytes.Contains(data, []byte("application started")) || !bytes.Contains(data, []byte("details in protected log")) ||
		!bytes.Contains(data, []byte("CRASH")) {
		t.Fatalf("unexpected diagnostics: %q", data)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected private log: %v", err)
	}
}

func TestDiagnosticRejectsLogLinks(t *testing.T) {
	for _, link := range []func(string, string) error{os.Symlink, os.Link} {
		dir := t.TempDir()
		path := filepath.Join(dir, "other")
		if err := os.WriteFile(path, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := link(path, filepath.Join(dir, logFileName)); err != nil {
			t.Fatal(err)
		}
		if d, err := openDiagnostic(dir); err == nil {
			_ = d.file.Close()
			t.Fatal("accepted log alias")
		}
	}
}
