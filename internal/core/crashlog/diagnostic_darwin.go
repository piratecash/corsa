//go:build !ios

package crashlog

import (
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sys/unix"
)

// diagnostic receives the message template after zerolog's level gate. Never
// serialize the event: it can contain addresses, paths, errors and panic data.
type diagnostic struct {
	mu   sync.Mutex
	file *os.File
	size int64
}

func openDiagnostic(dir string) (*diagnostic, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	fd, err := unix.Open(dir, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(fd) }()
	n, err := unix.Openat(fd, logFileName, unix.O_WRONLY|unix.O_APPEND|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(n), logFileName)
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 ||
		info.Sys().(*syscall.Stat_t).Nlink != 1 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		_ = file.Close()
		return nil, fmt.Errorf("unsafe diagnostic log: expected a private regular file")
	}
	return &diagnostic{file: file, size: info.Size()}, nil
}

func (d *diagnostic) Run(_ *zerolog.Event, level zerolog.Level, msg string) {
	switch msg {
	case "application started", "corsa-desktop starting", "corsa-node starting",
		"starting node", "logging initialised", "desktop identity loaded",
		"storage opening state database", "storage state database ready",
		"storage state database refused", "storage state database closed", "storage close failed",
		"rpc server started", "rpc server failed to start", "rpc server shutdown failed",
		"desktop shutdown timed out", "closed inbound connections for shutdown",
		"peer state load failed", "peer state save failed", "peer session send failed",
		"heartbeat failed, peer stalled", "reject connection: session handshake failed",
		"deep link socket listening", "cannot lock Corsa profile", "cannot initialize corsa-node",
		"corsa-desktop exited with error", "corsa-node exited with error", "CRASH":
	default:
		if level < zerolog.WarnLevel || level > zerolog.PanicLevel {
			return
		}
		msg = "details in protected log"
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.size >= maxLogSize {
		// Operate only on the originally opened descriptor, never reopen a
		// public pathname for destructive writes.
		if err := d.file.Truncate(0); err != nil {
			return
		}
		d.size = 0
	}
	n, _ := fmt.Fprintf(d.file, "%s %-5s %s\n", time.Now().UTC().Format(time.RFC3339), level.String(), msg)
	d.size += int64(n)
}

func withDiagnostic(logger zerolog.Logger, dir string) (zerolog.Logger, func()) {
	d, err := openDiagnostic(dir)
	if err != nil {
		logger.Warn().Err(err).Msg("terminal diagnostic log unavailable")
		return logger, func() {}
	}
	return logger.Hook(d), func() { _ = d.file.Close() }
}
