package capture

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// maxSessionsPerProcess is the global soft limit on concurrent capture
// writer goroutines (plan §9).
const maxSessionsPerProcess = 1024

var errCaptureStopped = errors.New("capture stopped while opening writer")

// ---------------------------------------------------------------------------
// Capture rule — a standing instruction to capture future traffic
// ---------------------------------------------------------------------------

type rule struct {
	scope     domain.CaptureScope
	target    netip.Addr // meaningful for by_ip; zero for all
	format    domain.CaptureFormat
	createdAt time.Time
}

func (r *rule) key() string {
	switch r.scope {
	case domain.CaptureScopeIP:
		return "ip:" + r.target.String()
	case domain.CaptureScopeAll:
		return "all"
	default:
		return "conn_id"
	}
}

// ---------------------------------------------------------------------------
// ManagerOpts — required dependencies for the Manager
// ---------------------------------------------------------------------------

// ManagerOpts bundles the required dependencies for the Manager constructor.
type ManagerOpts struct {
	// BaseDir is the root directory for capture files (plan §6.1).
	// e.g. cfg.EffectiveDataDir() + "/debug/traffic-captures"
	BaseDir string

	// Clock returns the current time. Injected so business logic never
	// calls time.Now() directly (CLAUDE.md + plan §4.5).
	Clock func() time.Time

	// ConnResolver resolves connection metadata from the node registry.
	ConnResolver ConnResolver

	// Factory creates a Writer for the given path.
	// If nil, the manager opens protected files within its storage budget.
	Factory WriterFactory

	// OnSessionEvicted reports automatic teardown after writer cleanup,
	// including disconnect, setup failure and shutdown. Explicit stops use
	// their own result. The callback runs without manager or session locks
	// on a worker that Close joins and must not block.
	OnSessionEvicted func(snap SessionSnapshot, cause error)
}

// ---------------------------------------------------------------------------
// Manager — single source of truth for recording state (plan §4.1)
// ---------------------------------------------------------------------------

// Manager owns active capture rules, capture sessions, and file writers.
//
// Lifecycle: created by node.Service in NewService, ctx-bound to the Service
// lifecycle context (Service.runCtx), and closed when Service.Run returns.
type Manager struct {
	mu       sync.Mutex
	ctx      context.Context
	cancel   context.CancelFunc
	clock    func() time.Time
	baseDir  string
	resolver ConnResolver
	factory  WriterFactory

	// sessions is keyed by ConnID — one capture session per live connection.
	sessions map[domain.ConnID]*session

	// The lifetime of an opening or draining writer can exceed its map
	// membership. Reserve a worker slot under mu before releasing the
	// registration lock, and return it only when the file is closed.
	workers sync.WaitGroup
	live    int

	// rules is the set of standing capture instructions (by_ip, all).
	// by_conn_id does not produce rules — it is a one-shot action.
	rules map[string]*rule

	// onEvicted mirrors ManagerOpts.OnSessionEvicted (nil when unset).
	onEvicted func(snap SessionSnapshot, cause error)
}

// NewManager creates a capture Manager bound to the given context.
// The context should derive from the Service run context so that
// graceful shutdown triggers drain (plan §4.5).
func NewManager(ctx context.Context, opts ManagerOpts) *Manager {
	derived, cancel := context.WithCancel(ctx)
	factory := opts.Factory
	if factory == nil {
		storage := &captureStorage{baseDir: opts.BaseDir, free: captureFreeBytes}
		factory = storage.create
	} else {
		factory = func(path string) (Writer, error) {
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				return nil, fmt.Errorf("capture directory: %w", err)
			}
			return opts.Factory(path)
		}
	}
	return &Manager{
		ctx:       derived,
		cancel:    cancel,
		clock:     opts.Clock,
		baseDir:   opts.BaseDir,
		resolver:  opts.ConnResolver,
		factory:   factory,
		sessions:  make(map[domain.ConnID]*session),
		rules:     make(map[string]*rule),
		onEvicted: opts.OnSessionEvicted,
	}
}

// notifyEvicted invokes the OnSessionEvicted hook when configured, passing
// the session's terminal snapshot (diagnostics survive eviction this way —
// after removal from m.sessions they are unrecoverable). Must be called
// without m.mu held — the hook may call back into snapshot getters.
func (m *Manager) notifyEvicted(s *session, cause error) {
	if m.onEvicted != nil {
		m.onEvicted(s.snapshot(), cause)
	}
}

// Close seals admission under the registration lock and joins all workers,
// including sessions already removed by a disconnect or explicit stop.
func (m *Manager) Close() {
	m.mu.Lock()
	m.cancel()
	clear(m.rules)
	for _, s := range m.sessions {
		s.initiateStop()
	}
	m.mu.Unlock()
	m.workers.Wait()
}

// -----------------------------------------------------------------------
// Start commands (plan §5.1, §5.2)
// -----------------------------------------------------------------------

// StartByConnIDs starts capture for the given conn_ids.
func (m *Manager) StartByConnIDs(connIDs []domain.ConnID, format domain.CaptureFormat) StartResult {
	sessionDir := m.newSessionDir()
	var result StartResult

	for _, id := range connIDs {
		info, ok := m.resolver.ConnInfoByID(id)
		if !ok {
			result.NotFound = append(result.NotFound, fmt.Sprintf("conn_id=%d", id))
			continue
		}
		m.classifyStart(&result, info, format, domain.CaptureScopeConnID, sessionDir)
	}
	return result
}

// StartByIPs installs by_ip rules and starts capture for current matches.
func (m *Manager) StartByIPs(ips []netip.Addr, format domain.CaptureFormat) StartResult {
	sessionDir := m.newSessionDir()
	var result StartResult

	for _, ip := range ips {
		r := &rule{
			scope:     domain.CaptureScopeIP,
			target:    ip,
			format:    format,
			createdAt: m.clock(),
		}

		m.mu.Lock()
		if m.ctx.Err() != nil {
			m.mu.Unlock()
			result.Errors = append(result.Errors, "capture manager closed")
			return result
		}
		key := r.key()
		if existing, ok := m.rules[key]; ok && existing.format != format {
			m.mu.Unlock()
			result.Conflicts = append(result.Conflicts,
				fmt.Sprintf("ip=%s: rule exists with format=%s", ip, existing.format))
			continue
		}
		m.rules[key] = r
		m.mu.Unlock()

		conns := m.resolver.ConnInfoByIP(ip)
		ruleEntry := RuleEntry{
			Scope:     domain.CaptureScopeIP,
			Target:    ip,
			Format:    format,
			CreatedAt: r.createdAt,
		}

		for _, info := range conns {
			status := m.classifyStart(&result, info, format, domain.CaptureScopeIP, sessionDir)
			if status == startCreated || status == startAlreadyActive {
				ruleEntry.MatchedConnIDs = append(ruleEntry.MatchedConnIDs, info.ConnID)
			}
		}

		if len(conns) == 0 {
			result.NotFound = append(result.NotFound, fmt.Sprintf("ip=%s: no current connections", ip))
		}
		result.InstalledRules = append(result.InstalledRules, ruleEntry)
	}
	return result
}

// StartAll installs the global all rule and starts capture for every live connection.
func (m *Manager) StartAll(format domain.CaptureFormat) StartResult {
	sessionDir := m.newSessionDir()
	var result StartResult

	r := &rule{
		scope:     domain.CaptureScopeAll,
		format:    format,
		createdAt: m.clock(),
	}

	m.mu.Lock()
	if m.ctx.Err() != nil {
		m.mu.Unlock()
		result.Errors = append(result.Errors, "capture manager closed")
		return result
	}
	key := r.key()
	if existing, ok := m.rules[key]; ok && existing.format != format {
		m.mu.Unlock()
		result.Conflicts = append(result.Conflicts,
			fmt.Sprintf("all: rule exists with format=%s", existing.format))
		return result
	}
	m.rules[key] = r
	m.mu.Unlock()

	conns := m.resolver.AllConnInfo()
	ruleEntry := RuleEntry{
		Scope:     domain.CaptureScopeAll,
		Format:    format,
		CreatedAt: r.createdAt,
	}

	for _, info := range conns {
		status := m.classifyStart(&result, info, format, domain.CaptureScopeAll, sessionDir)
		if status == startCreated || status == startAlreadyActive {
			ruleEntry.MatchedConnIDs = append(ruleEntry.MatchedConnIDs, info.ConnID)
		}
	}

	result.InstalledRules = append(result.InstalledRules, ruleEntry)
	return result
}

// -----------------------------------------------------------------------
// Stop commands (plan §5.3)
// -----------------------------------------------------------------------

// A pending stop releases the registration immediately, so an operator
// can replace it while the old factory is blocked. Close joins the factory.
// Active stops wait for the full writer result, including Sync and Close.
func (result *StopResult) stop(s *session) {
	s.initiateStop()
	s.waitDone()
	snap := s.snapshot()
	result.Stopped = append(result.Stopped, snapshotToStartEntry(snap))
	if snap.Error != "" {
		result.Errors = append(result.Errors, fmt.Sprintf("conn_id=%d: %s", snap.ConnID, snap.Error))
	}
}

// StopByConnIDs stops capture for the given conn_ids.
func (m *Manager) StopByConnIDs(connIDs []domain.ConnID) StopResult {
	var result StopResult
	for _, id := range connIDs {
		m.mu.Lock()
		s, ok := m.sessions[id]
		if !ok {
			m.mu.Unlock()
			result.NotFound = append(result.NotFound, fmt.Sprintf("conn_id=%d", id))
			continue
		}
		delete(m.sessions, id)
		m.mu.Unlock()

		result.stop(s)
	}
	return result
}

// StopByIPs stops capture sessions and removes by_ip rules for the given IPs.
func (m *Manager) StopByIPs(ips []netip.Addr) StopResult {
	var result StopResult
	for _, ip := range ips {
		key := "ip:" + ip.String()

		m.mu.Lock()
		r, ruleExists := m.rules[key]
		delete(m.rules, key)

		var toStop []*session
		for id, s := range m.sessions {
			if s.remoteIP == ip {
				toStop = append(toStop, s)
				delete(m.sessions, id)
			}
		}
		m.mu.Unlock()

		if ruleExists {
			re := RuleEntry{
				Scope:     r.scope,
				Target:    ip,
				Format:    r.format,
				CreatedAt: r.createdAt,
			}
			for _, s := range toStop {
				re.MatchedConnIDs = append(re.MatchedConnIDs, s.connID)
			}
			result.RemovedRules = append(result.RemovedRules, re)
		}

		for _, s := range toStop {
			result.stop(s)
		}

		if !ruleExists && len(toStop) == 0 {
			result.NotFound = append(result.NotFound, fmt.Sprintf("ip=%s", ip))
		}
	}
	return result
}

// StopAll stops all capture sessions and removes all rules (plan §5.3: scope=all).
func (m *Manager) StopAll() StopResult {
	var result StopResult

	m.mu.Lock()
	for _, r := range m.rules {
		result.RemovedRules = append(result.RemovedRules, RuleEntry{
			Scope:     r.scope,
			Target:    r.target,
			Format:    r.format,
			CreatedAt: r.createdAt,
		})
	}
	m.rules = make(map[string]*rule)

	toStop := make([]*session, 0, len(m.sessions))
	for _, s := range m.sessions {
		toStop = append(toStop, s)
	}
	m.sessions = make(map[domain.ConnID]*session)
	m.mu.Unlock()

	for _, s := range toStop {
		result.stop(s)
	}
	return result
}

// -----------------------------------------------------------------------
// Lifecycle hooks for future connections (plan §4.6)
// -----------------------------------------------------------------------

// OnNewConnection is called from connection lifecycle hooks (inbound
// registerInboundConn, outbound attachOutboundNetCore) to check if any
// standing rule matches the new connection. Only return the reservation
// made by this hook. A concurrent manual start publishes its own result.
//
// Must be lock-safe and short — called from paths that may hold the
// service mutex. Heavy work (file creation, goroutine start) is deferred.
func (m *Manager) OnNewConnection(info ConnInfo) *StartEntry {
	m.mu.Lock()
	if m.ctx.Err() != nil || len(m.rules) == 0 {
		m.mu.Unlock()
		return nil
	}

	// Priority: by_ip > all (plan §5.2).
	var matched *rule
	ipKey := "ip:" + info.RemoteIP.String()
	if r, ok := m.rules[ipKey]; ok {
		matched = r
	} else if r, ok := m.rules["all"]; ok {
		matched = r
	}

	if matched == nil {
		m.mu.Unlock()
		return nil
	}

	if _, exists := m.sessions[info.ConnID]; exists {
		m.mu.Unlock()
		return nil
	}

	if m.live >= maxSessionsPerProcess {
		m.mu.Unlock()
		log.Warn().
			Uint64("conn_id", uint64(info.ConnID)).
			Msg("capture: session limit reached, cannot auto-start")
		return nil
	}

	rCopy := *matched
	now := m.clock()

	// Phase 1: register a pending session synchronously so that
	// EnqueueRecv/EnqueueSend can buffer events immediately.
	// This eliminates the first-frame loss window.
	sessionDir := m.newSessionDir()
	fileName := buildFileName(now, info.RemoteIP, info.ConnID, info.PeerDir)
	filePath := filepath.Join(sessionDir, fileName)

	s := newSession(sessionOpts{
		connID:    info.ConnID,
		remoteIP:  info.RemoteIP,
		peerDir:   info.PeerDir,
		format:    rCopy.format,
		scope:     rCopy.scope,
		filePath:  filePath,
		startedAt: now,
		writer:    nil, // pending — no file yet
	})
	m.reserveLocked(s)
	entry := snapshotToStartEntry(s.snapshot())
	m.mu.Unlock()
	go m.runSession(s, false)
	return &entry
}

// OnConnectionClosed is called when a connection is torn down.
// Stops the capture session (if any) for the given conn_id.
func (m *Manager) OnConnectionClosed(connID domain.ConnID) {
	m.mu.Lock()
	s, ok := m.sessions[connID]
	if !ok {
		m.mu.Unlock()
		return
	}
	s.disconnected = true
	delete(m.sessions, connID)
	m.mu.Unlock()

	s.initiateStop()
	// Let the writer drain in the background — don't block teardown.
}

// -----------------------------------------------------------------------
// Enqueue helpers — called from wire taps
// -----------------------------------------------------------------------

// EnqueueRecv records an inbound wire event. Non-blocking.
func (m *Manager) EnqueueRecv(connID domain.ConnID, raw string, kind domain.PayloadKind) {
	m.mu.Lock()
	s, ok := m.sessions[connID]
	m.mu.Unlock()
	if !ok {
		return
	}
	s.enqueue(Event{
		Ts:      m.clock(),
		WireDir: domain.WireDirectionIn,
		Kind:    kind,
		Raw:     raw,
	})
}

// HasSession reports whether a capture session currently exists for connID.
//
// It is the cheap pre-check the outbound tap (captureSinkAdapter.OnSendAttempt)
// uses to skip the per-frame string copy + payload classification when nothing
// is capturing this connection — the common production case. EnqueueSend re-
// checks the same sessions map under the lock and drops the event when absent,
// so gating on this is behavior-preserving: at worst a session created in the
// race window between this check and the send misses its very first in-flight
// frame, which is acceptable for a best-effort diagnostic tap.
func (m *Manager) HasSession(connID domain.ConnID) bool {
	m.mu.Lock()
	_, ok := m.sessions[connID]
	m.mu.Unlock()
	return ok
}

// EnqueueSend records an outbound wire event with its send outcome. Non-blocking.
func (m *Manager) EnqueueSend(connID domain.ConnID, raw string, kind domain.PayloadKind, outcome domain.SendOutcome) {
	m.mu.Lock()
	s, ok := m.sessions[connID]
	m.mu.Unlock()
	if !ok {
		return
	}
	s.enqueue(Event{
		Ts:      m.clock(),
		WireDir: domain.WireDirectionOut,
		Outcome: outcome,
		Kind:    kind,
		Raw:     raw,
	})
}

// -----------------------------------------------------------------------
// Snapshot for PeerHealth / getActivePeers
// -----------------------------------------------------------------------

// SessionSnapshotByID returns the diagnostic snapshot for a specific conn_id.
func (m *Manager) SessionSnapshotByID(connID domain.ConnID) (SessionSnapshot, bool) {
	m.mu.Lock()
	s, ok := m.sessions[connID]
	m.mu.Unlock()
	if !ok {
		return SessionSnapshot{}, false
	}
	return s.snapshot(), true
}

// AllSessionSnapshots returns diagnostic snapshots for all active captures.
func (m *Manager) AllSessionSnapshots() []SessionSnapshot {
	m.mu.Lock()
	list := make([]*session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.Unlock()

	out := make([]SessionSnapshot, 0, len(list))
	for _, s := range list {
		out = append(out, s.snapshot())
	}
	return out
}

// HasActiveCaptures reports whether any capture is currently running.
func (m *Manager) HasActiveCaptures() bool {
	m.mu.Lock()
	n := len(m.sessions)
	m.mu.Unlock()
	return n > 0
}

func (m *Manager) reserveLocked(s *session) {
	m.sessions[s.connID] = s
	m.live++
	m.workers.Add(1)
}

// One worker owns the entire factory → writer → final report lifetime.
// Manual starts wait for the open result. A standing rule never blocks a
// connection hook on filesystem work.
func (m *Manager) runSession(s *session, manual bool) {
	defer m.workers.Done()
	s.openErr = m.openWriter(s, manual)
	if s.openErr != nil {
		s.initiateStop()
		m.finishSession(s, s.openErr, !manual)
		close(s.opened)
		return
	}
	close(s.opened)
	if !manual {
		log.Info().Uint64("conn_id", uint64(s.connID)).Str("scope", s.scope.String()).
			Str("file", s.filePath).Msg("capture: auto-started by standing rule")
	}
	s.runWriter(m.ctx.Done())
	m.finishSession(s, nil, true)
}

func (m *Manager) openWriter(s *session, manual bool) error {
	if manual {
		// The bulk snapshot may predate a disconnect. Never take the node
		// registry lock under m.mu. Later disconnects see the reservation.
		current, ok := m.resolver.ConnInfoByID(s.connID)
		if !ok || current.RemoteIP != s.remoteIP || current.PeerDir != s.peerDir || current.ConnID != s.connID {
			return fmt.Errorf("connection closed before capture started")
		}
	}
	w, err := m.factory(s.filePath)
	if err != nil {
		log.Error().Err(err).Str("path", s.filePath).Msg("capture: open writer failed")
		return err
	}
	m.mu.Lock()
	current := m.sessions[s.connID]
	attached := m.ctx.Err() == nil && current == s && s.attachWriter(w)
	drain := current == s || (current == nil && s.disconnected)
	m.mu.Unlock()
	if !attached {
		if drain {
			s.drainPending(w)
			return errCaptureStopped
		}
		// An explicit stop or replacement cancelled the pending capture.
		if err := w.Close(); err != nil {
			s.setError(fmt.Errorf("capture close: %w", err))
			return err
		}
		return errCaptureStopped
	}
	return nil
}

// An explicit stop reports its own outcome. A disconnect removes the map
// entry immediately and delegates the final report here. Never evict or
// report a replacement as stopped.
func (m *Manager) finishSession(s *session, cause error, report bool) {
	m.mu.Lock()
	current := m.sessions[s.connID]
	if current == s {
		delete(m.sessions, s.connID)
	}
	m.live--
	notify := (current == s && report) || (current == nil && s.disconnected)
	m.mu.Unlock()
	if notify {
		if errors.Is(cause, errCaptureStopped) {
			cause = nil
		}
		m.notifyEvicted(s, cause)
	}
}

// -----------------------------------------------------------------------
// Internal helpers
// -----------------------------------------------------------------------

type startStatus int

const (
	startCreated startStatus = iota
	startAlreadyActive
	startConflict
	startError
	startLimitReached
)

// classifyStart attempts to start a session for a single connection and
// appends the result to the appropriate bucket of the StartResult.
// Returns the status for the caller's rule-entry bookkeeping.
func (m *Manager) classifyStart(
	result *StartResult,
	info ConnInfo,
	format domain.CaptureFormat,
	scope domain.CaptureScope,
	sessionDir string,
) startStatus {
	entry, status := m.startSessionForConn(info, format, scope, sessionDir)
	switch status {
	case startCreated:
		result.Started = append(result.Started, entry)
	case startAlreadyActive:
		result.AlreadyActive = append(result.AlreadyActive, entry)
	case startConflict:
		result.Conflicts = append(result.Conflicts, fmt.Sprintf("conn_id=%d: format conflict", info.ConnID))
	case startLimitReached:
		result.Errors = append(result.Errors, fmt.Sprintf("conn_id=%d: session limit reached (%d)", info.ConnID, maxSessionsPerProcess))
	case startError:
		result.Errors = append(result.Errors, fmt.Sprintf("conn_id=%d: %s", info.ConnID, entry.FilePath))
	}
	return status
}

func (m *Manager) startSessionForConn(
	info ConnInfo,
	format domain.CaptureFormat,
	scope domain.CaptureScope,
	sessionDir string,
) (StartEntry, startStatus) {
	m.mu.Lock()
	if m.ctx.Err() != nil {
		m.mu.Unlock()
		return StartEntry{FilePath: "capture manager closed"}, startError
	}

	if existing, ok := m.sessions[info.ConnID]; ok {
		m.mu.Unlock()
		if existing.format != format {
			return StartEntry{}, startConflict
		}
		return m.openResult(existing, startAlreadyActive)
	}

	if m.live >= maxSessionsPerProcess {
		m.mu.Unlock()
		return StartEntry{}, startLimitReached
	}
	// Reserve before opening the file. Disconnect and explicit stop can
	// now retire the exact owner while the factory is blocked.
	now := m.clock()
	fileName := buildFileName(now, info.RemoteIP, info.ConnID, info.PeerDir)
	filePath := filepath.Join(sessionDir, fileName)
	s := newSession(sessionOpts{
		connID:    info.ConnID,
		remoteIP:  info.RemoteIP,
		peerDir:   info.PeerDir,
		format:    format,
		scope:     scope,
		filePath:  filePath,
		startedAt: now,
	})
	m.reserveLocked(s)
	m.mu.Unlock()
	go m.runSession(s, true)
	return m.openResult(s, startCreated)
}

// A reservation buffers traffic but is not a successful manual start. A
// concurrent command must never publish AlreadyActive for a failed open.
func (m *Manager) openResult(s *session, success startStatus) (StartEntry, startStatus) {
	<-s.opened
	if s.openErr != nil {
		return StartEntry{FilePath: s.openErr.Error()}, startError
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions[s.connID] != s || m.ctx.Err() != nil {
		return StartEntry{FilePath: errCaptureStopped.Error()}, startError
	}
	return snapshotToStartEntry(s.snapshot()), success
}

func (m *Manager) newSessionDir() string {
	ts := m.clock().UTC().Format("2006-01-02T15-04-05Z")
	return filepath.Join(m.baseDir, ts+"-"+rand.Text())
}

// buildFileName constructs a filesystem-safe capture file name (plan §6.2).
func buildFileName(ts time.Time, ip netip.Addr, connID domain.ConnID, dir domain.PeerDirection) string {
	tsStr := ts.UTC().Format("2006-01-02T15-04-05.000Z")
	ipStr := domain.FormatIPForFilename(ip)
	return fmt.Sprintf("%s__ip=%s__conn=%d__peerdir=%s.jsonl",
		tsStr, ipStr, connID, dir)
}

func snapshotToStartEntry(snap SessionSnapshot) StartEntry {
	return StartEntry{
		ConnID:        snap.ConnID,
		RemoteIP:      snap.RemoteIP,
		PeerDir:       snap.PeerDirection,
		Format:        snap.Format,
		FilePath:      snap.FilePath,
		Error:         snap.Error,
		DroppedEvents: snap.DroppedEvents,
	}
}
