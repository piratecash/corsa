package service

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/ebus"
)

func TestApplyCaptureStoppedIgnoresReplacedWriter(t *testing.T) {
	m := newTestMonitor()
	startedAt := time.Now()
	// The second start reuses the connection before the first Sync returns.
	// Even a coarse clock returning the same timestamp must distinguish them.
	for _, path := range []string{"old/capture.jsonl", "new/capture.jsonl"} {
		m.applyCaptureStarted(ebus.CaptureSessionStarted{ConnID: 42, StartedAt: &startedAt, FilePath: path})
	}
	m.applyCaptureStopped(ebus.CaptureSessionStopped{
		ConnID: 42, FilePath: "old/capture.jsonl", Error: "sync failed", DroppedEvents: 2,
	})
	session := m.status.CaptureSessions[42]
	if !session.Active || session.StoppedAt.Valid() || session.Error != "" || session.DroppedEvents != 0 {
		t.Fatalf("late stop changed the replacement: %+v", session)
	}
	m.applyCaptureStopped(ebus.CaptureSessionStopped{ConnID: 42, FilePath: "new/capture.jsonl", DroppedEvents: 1})
	if got := m.status.CaptureSessions[42]; got.Active || !got.StoppedAt.Valid() || got.DroppedEvents != 1 {
		t.Fatalf("replacement's own stop missing: %+v", got)
	}
}
