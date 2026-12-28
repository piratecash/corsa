package capture_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/piratecash/corsa/internal/core/capture"
	"github.com/piratecash/corsa/internal/core/domain"
)

func waitCapture[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("capture operation did not complete")
		var zero T
		return zero
	}
}

func TestManualCaptureDisconnectDuringOpen(t *testing.T) {
	info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
	resolver, conns := testResolver(t, info)
	opened, release := make(chan struct{}), make(chan struct{})
	writer, buf := newMockWriterWithBuffer(t)
	m := capture.NewManager(t.Context(), capture.ManagerOpts{
		BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
		Factory: func(string) (capture.Writer, error) {
			close(opened)
			<-release
			return writer, nil
		},
	})
	defer m.Close()
	result := make(chan capture.StartResult, 1)
	go func() { result <- m.StartByConnIDs([]domain.ConnID{info.ConnID}, domain.CaptureFormatCompact) }()
	waitCapture(t, opened)
	reserved := m.HasSession(info.ConnID)
	delete(conns, info.ConnID)
	m.OnConnectionClosed(info.ConnID)
	close(release)
	got := waitCapture(t, result)
	if !reserved || len(got.Started) != 0 || len(got.Errors) != 1 || m.HasActiveCaptures() || !buf.IsClosed() {
		t.Fatalf("retired reservation still active or writer leaked: reserved=%v result=%+v closed=%v", reserved, got, buf.IsClosed())
	}
}

func TestManualCaptureRechecksConnectionAfterBulkSnapshot(t *testing.T) {
	a := capture.ConnInfo{ConnID: 1, RemoteIP: testIP, PeerDir: domain.PeerDirectionInbound}
	b := capture.ConnInfo{ConnID: 2, RemoteIP: testIP, PeerDir: domain.PeerDirectionInbound}
	resolver, conns := testResolver(t, a, b)
	calls := 0
	m := capture.NewManager(context.Background(), capture.ManagerOpts{
		BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
		Factory: func(string) (capture.Writer, error) {
			calls++
			// The other connection disappears between the bulk lookup and
			// its turn. Its disconnect hook has no reservation to retire yet.
			clear(conns)
			writer, _ := newMockWriterWithBuffer(t)
			return writer, nil
		},
	})
	defer m.Close()
	res := m.StartAll(domain.CaptureFormatCompact)
	if len(res.Started) != 1 || len(res.Errors) != 1 || calls != 1 {
		t.Fatalf("opened stale bulk entry: calls=%d result=%+v", calls, res)
	}
}

type lifecycleWriter struct {
	sync  func() error
	close func() error
}

func (w lifecycleWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w lifecycleWriter) Sync() error                 { return w.sync() }
func (w lifecycleWriter) Close() error                { return w.close() }

func TestManagerCloseWaitsForDetachedWriterAndFinalReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
		resolver, _ := testResolver(t, info)
		syncGate, closeGate := make(chan struct{}), make(chan struct{})
		writer := lifecycleWriter{
			sync:  func() error { <-syncGate; return errors.New("sync failed") },
			close: func() error { <-closeGate; return errors.New("close failed") },
		}
		var reports []capture.SessionSnapshot
		m := capture.NewManager(t.Context(), capture.ManagerOpts{
			BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
			Factory:          func(string) (capture.Writer, error) { return writer, nil },
			OnSessionEvicted: func(s capture.SessionSnapshot, _ error) { reports = append(reports, s) },
		})
		if len(m.StartByConnIDs([]domain.ConnID{info.ConnID}, domain.CaptureFormatCompact).Started) != 1 {
			t.Fatal("expected writer")
		}
		m.OnConnectionClosed(info.ConnID)
		stopped := false
		go func() { m.Close(); stopped = true }()
		synctest.Wait()
		if stopped || len(reports) > 0 {
			t.Error("manager returned or reported before sync")
		}
		close(syncGate)
		synctest.Wait()
		if stopped || len(reports) > 0 {
			t.Error("manager returned or reported before close")
		}
		close(closeGate)
		synctest.Wait()
		if !stopped || len(reports) != 1 || reports[0].Recording ||
			!strings.Contains(reports[0].Error, "sync failed") || !strings.Contains(reports[0].Error, "close failed") {
			t.Fatalf("close=%v reports=%+v", stopped, reports)
		}
	})
}

func TestManagerCloseWaitsForPendingFactory(t *testing.T) {
	for _, mode := range []string{"manual", "auto"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
				resolver, conns := testResolver(t)
				gate, entered := make(chan struct{}), make(chan struct{})
				closed := false
				writer := lifecycleWriter{
					sync:  func() error { return nil },
					close: func() error { closed = true; return nil },
				}
				m := capture.NewManager(t.Context(), capture.ManagerOpts{
					BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
					Factory: func(string) (capture.Writer, error) {
						close(entered)
						<-gate
						return writer, nil
					},
				})
				m.StartAll(domain.CaptureFormatCompact)
				conns[info.ConnID] = info
				if mode == "auto" {
					m.OnNewConnection(info)
				} else {
					go m.StartByConnIDs([]domain.ConnID{info.ConnID}, domain.CaptureFormatCompact)
				}
				waitCapture(t, entered)
				stopped := false
				go func() { m.Close(); stopped = true }()
				synctest.Wait()
				if stopped {
					t.Error("manager returned before factory")
				}
				close(gate)
				synctest.Wait()
				if !stopped || !closed || m.HasActiveCaptures() {
					t.Fatalf("close=%v writer closed=%v active=%v", stopped, closed, m.HasActiveCaptures())
				}
				m.OnNewConnection(info)
				byID := m.StartByConnIDs([]domain.ConnID{info.ConnID}, domain.CaptureFormatCompact)
				all := m.StartAll(domain.CaptureFormatCompact)
				if m.HasActiveCaptures() || len(byID.Errors) != 1 || len(all.InstalledRules) != 0 || len(all.Errors) != 1 {
					t.Fatal("manager admitted new work after shutdown")
				}
				m.Close()
			})
		})
	}
}

func TestManagerStopSurfacesTerminalErrors(t *testing.T) {
	info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
	resolver, _ := testResolver(t, info)
	m := capture.NewManager(t.Context(), capture.ManagerOpts{
		BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
		Factory: func(string) (capture.Writer, error) {
			return lifecycleWriter{
				sync:  func() error { return errors.New("sync failed") },
				close: func() error { return errors.New("close failed") },
			}, nil
		},
	})
	defer m.Close()
	m.StartAll(domain.CaptureFormatCompact)
	res := m.StopAll()
	if len(res.Stopped) != 1 || len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "sync failed") ||
		!strings.Contains(res.Stopped[0].Error, "close failed") {
		t.Fatalf("missing terminal error: %+v", res)
	}
}

func TestManagerConcurrentStartsShareOpenFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
		resolver, conns := testResolver(t)
		entered, release := make(chan struct{}), make(chan struct{})
		m := capture.NewManager(t.Context(), capture.ManagerOpts{
			BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
			Factory: func(string) (capture.Writer, error) {
				close(entered)
				<-release
				return nil, errors.New("open failed")
			},
		})
		m.StartAll(domain.CaptureFormatCompact)
		conns[info.ConnID] = info
		results := make(chan capture.StartResult, 2)
		start := func() { results <- m.StartByConnIDs([]domain.ConnID{info.ConnID}, domain.CaptureFormatCompact) }
		go start()
		waitCapture(t, entered)
		if entry := m.OnNewConnection(info); entry != nil {
			t.Error("connection hook announced a pending manual start")
		}
		go start()
		synctest.Wait()
		if len(results) != 0 {
			t.Error("parallel start answered before the factory")
		}
		close(release)
		for range 2 {
			got := waitCapture(t, results)
			if len(got.Started)+len(got.AlreadyActive) != 0 || len(got.Errors) != 1 || !strings.Contains(got.Errors[0], "open failed") {
				t.Errorf("expected shared failure, got %+v", got)
			}
		}
		m.Close()
	})
}

func TestManagerDisconnectDrainsEventsAcceptedBeforeOpen(t *testing.T) {
	resolver, conns := testResolver(t)
	info := capture.ConnInfo{ConnID: 42, RemoteIP: testIP, PeerDir: domain.PeerDirectionOutbound}
	entered, release := make(chan struct{}), make(chan struct{})
	writer, buf := newMockWriterWithBuffer(t)
	m := capture.NewManager(t.Context(), capture.ManagerOpts{
		BaseDir: t.TempDir(), Clock: time.Now, ConnResolver: resolver,
		Factory: func(string) (capture.Writer, error) {
			close(entered)
			<-release
			return writer, nil
		},
	})
	m.StartAll(domain.CaptureFormatCompact)
	conns[info.ConnID] = info
	m.OnNewConnection(info)
	waitCapture(t, entered)
	m.EnqueueRecv(info.ConnID, `{"type":"queued"}`, domain.PayloadKindJSON)
	m.OnConnectionClosed(info.ConnID)
	close(release)
	m.Close()
	if !buf.IsClosed() || !strings.Contains(buf.String(), "queued") {
		t.Fatalf("pending tail lost: closed=%v body=%q", buf.IsClosed(), buf.String())
	}
}
