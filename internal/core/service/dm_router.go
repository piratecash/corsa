package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
)

type UIEventType int

const (
	// UIEventMessagesUpdated — activeMessages changed (new message, receipt update, conversation switch).
	UIEventMessagesUpdated UIEventType = iota + 1
	// UIEventSidebarUpdated — peers/peerOrder/unread/preview changed.
	UIEventSidebarUpdated
	// UIEventStatusUpdated — node status changed (monitor update or health poll).
	UIEventStatusUpdated
	// UIEventBeep — play notification sound for every incoming DM (sender ≠ us),
	// regardless of which chat is active. Emitted from all three code paths in
	// onNewMessage (non-active, mid-switch, active) and the repair-path in
	// repairUnreadFromHeaders as a fallback.
	UIEventBeep
)

// UIEvent is the payload the router sends to the UI layer.
// The UI does NOT interpret the event — it just calls Snapshot() to get fresh state.
type UIEvent struct {
	Type UIEventType
}

type RouterPeerState struct {
	Preview ConversationPreview
	// LastIncomingAt is when this peer last wrote to us, as recorded in the
	// chatlog. Preview answers a different question — it is the last row of
	// the thread, which in an ordinary conversation is our own reply — so a
	// consumer looking for evidence about the PEER cannot use it. The UI
	// spends this as the weakest form of "last online": a message can only
	// have been written by a node that was running.
	//
	// Held next to Preview rather than inside it because the two have
	// different update rules: Preview is replaced wholesale on every new
	// message, while this one advances only on incoming ones and is
	// recomputed from SQL when messages are deleted.
	LastIncomingAt domain.OptionalTime
	Unread         int
	// PendingDeletes is how many of this peer's messages the user has
	// deleted here and the peer has not confirmed deleting yet. It is the
	// only lasting trace of a deletion in the UI — the row itself is gone
	// the moment the user asks — so without it a request handed to an
	// offline peer would be invisible until the day it completes.
	PendingDeletes int
	// PendingConversationDelete says the user cleared this chat and the peer
	// has not confirmed clearing theirs. Apart from the count because it is
	// a different sentence: a wipe is one request about the conversation, so
	// folding it in would report "1 message waiting" for a thread of a
	// thousand.
	PendingConversationDelete bool
}

// RouterSnapshot is guaranteed consistent. The UI never writes to it.
type RouterSnapshot struct {
	TotalUnread    int // Sum of the unread messages in Peers.
	ActivePeer     domain.PeerIdentity
	PeerClicked    bool
	Peers          map[domain.PeerIdentity]*RouterPeerState // shallow copy, safe for read
	PeerOrder      []domain.PeerIdentity
	ActiveMessages []DirectMessage
	CacheReady     bool // true when cache is loaded for ActivePeer (empty chat vs still loading)
	// UnreadMarker is where the open conversation's "unread messages"
	// divider goes. Read live like ActivePeer: it belongs to the selection.
	UnreadMarker UnreadMarker
	NodeStatus   NodeStatus
	SendStatus   string
	MyAddress    domain.PeerIdentity

	// Generation is a monotonically increasing counter bumped on every
	// state mutation inside DMRouter. UI-side caches can compare this
	// single value instead of sampling individual fields — a generation
	// change guarantees that at least one piece of state differs.
	Generation uint64

	// DMGeneration counts rebuilds of the DM half only (Peers, PeerOrder,
	// ActiveMessages). Generation is the wrong gate for a cache derived
	// from those three: it also advances for resource samples and
	// peer-health deltas, 2-3 times a second, while this half is reused
	// byte-for-byte — a UI cache keyed on Generation therefore rebuilds
	// continuously over an unchanged conversation. Equal DMGeneration
	// guarantees the three collections are the SAME values (identical
	// backing arrays, not merely equal), so a consumer may keep anything
	// derived from them. It does not track the scalars (ActivePeer,
	// SendStatus, ...), which composeSnapshotLocked reads live.
	DMGeneration uint64
}

type DMRouter struct {
	client        *DesktopClient
	fileBridge    *FileTransferBridge
	eventBus      *ebus.Bus
	statusMonitor NodeStatusProvider

	// outbox schedules the queues of messages held for their recipients'
	// layer keys. Built in NewDMRouter, run from Start; its own mutex guards
	// its schedule (dm_outbox.go).
	outbox *dmOutbox

	// layerRejections counts the layer_rejected notices this author
	// received. Atomics: every inbound control DM updates them from its own
	// goroutine, and nothing else is kept with them.
	layerRejections layerRejectionCounters

	// deliveryStopper ends the node's delivery of an own message the router
	// settled undeliverable (dm_router_terminal_status.go): the client's
	// node, or nil for a client built without one, whose settlements stop
	// nothing because nothing delivers. Set in NewDMRouter; replaced only by
	// tests that observe what a settlement stops.
	deliveryStopper OutgoingDeliveryStopper

	// prepareAndSend performs the file_announce DM send inside
	// SendFileAnnounceFromComposer's goroutine. nil in production — the call
	// site falls back to fileBridge.PrepareAndSend. Overridable ONLY in tests,
	// so the stale-reply degrade (which strips ReplyTo before this call) can be
	// exercised without standing up a full node.
	prepareAndSend func(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM, meta domain.FileAnnouncePayload) (*AnnounceResult, error)

	// Shutdown tracking for every router-owned goroutine that can touch
	// the chatlog: fire-and-forget sends/selects, the startup goroutine,
	// ebus-triggered reload goroutines and the long-lived retry loops.
	// beginOp/endOp register work with inflight under opMu; ShutdownDrain
	// closes the gate (opClosed) so no NEW work can register — closing
	// the gate and waiting under the same mutex is what keeps
	// sync.WaitGroup's "no Add concurrent with Wait" contract — then
	// cancels the retry loops (loopCancel) and drains. The desktop
	// shutdown path runs this before closing sqlite.
	// noStartupAutoSelect suppresses opening the first conversation
	// during startup (initializeFromDB). Desktop wants the auto-open (a
	// chat pane with nothing in it is dead space); the phone-sized
	// single-pane layout does not — there the first screen must be the
	// contact list, and auto-opening would also clear that
	// conversation's unread badge for a chat the user never looked at.
	// Negated on purpose so the zero value keeps the historical
	// behaviour for routers built as struct literals (tests). Set via
	// SetStartupAutoSelect before Start; read under mu.
	noStartupAutoSelect bool

	opMu                          sync.RWMutex
	opClosed                      bool
	sendsClosed                   bool
	inflight                      sync.WaitGroup
	sendOps                       sync.WaitGroup
	loopOps                       sync.WaitGroup
	sendsDone, loopsDone, opsDone shutdownWait
	loopCtx                       context.Context
	// opCtx outlives loopCtx. It is the context of repository work that no
	// caller supplied one for — UI actions and ebus handlers — and it is
	// cancelled only at the very end of ShutdownDrain, after the bus has
	// drained. Sharing loopCtx here was a bug: StopLoops cancels that one
	// while handlers are still running, so the terminal delete and recovery
	// writes those handlers make would fail with context canceled.
	opCtx      context.Context
	opCancel   context.CancelFunc
	loopCancel context.CancelFunc

	// presenceClock is the source of "now" for last-online evidence: a
	// message dated after it is refused as evidence, so the value has to be
	// injectable for a test to place one in the future without waiting for
	// one. An injected func rather than a Clock interface is the project
	// convention (routing.Table, node.Service, datagram.Config), and it
	// defaults to time.Now in the constructor — a nil check at every call
	// site is a default nobody can see.
	presenceClock func() time.Time

	// history is where the sidebar's chatlog-derived state is read from. It is
	// the chatlog store in production and is injected here so a test can
	// supply a reader that fails — a read that fails while its siblings
	// succeed, or once and then not, is what the all-or-nothing rule and the
	// startup retry exist for, and a working SQLite produces neither on
	// demand.
	history chatHistoryReader

	// removals is the shared removal gate — the same object the message
	// store consults, so the router's rule ("no row while a removal runs")
	// and the store's rule ("no write while a removal runs") can never
	// disagree. Owned by the client, which builds it before the node holds
	// the store adapter.
	removals *removalGate

	// fileOpMu serializes file-transfer registration against the cleanups.
	// The map is guarded by mu; the mutexes in it are not — they are held
	// across the file bridge, which mu never is.
	fileOpMu map[domain.PeerIdentity]*sync.Mutex

	// backwardsEpoch counts, per peer, how many times something moved this
	// peer's derived state BACKWARDS. It exists because idempotent merges
	// only order ADDITIONS against each other — two writers adding the same
	// message end up in the same place whatever the order, but a read taken
	// before a deletion and applied after it puts the deleted message back,
	// and no amount of "take the maximum" prevents that.
	//
	// The rule every chatlog-derived write follows: capture the epoch BEFORE
	// the query, apply only if it is unchanged. A changed epoch means the
	// answer describes a conversation that no longer exists in that form,
	// and the work has to be redone rather than merged.
	//
	// Two counters, because the two things that move backwards are not the
	// same thing. Marking a conversation read lowers the BADGE and removes
	// no rows, so it cannot make a last-incoming answer wrong; a deletion
	// removes rows and invalidates both. One counter for both would make
	// every launch invalidate its own history scan — the conversation that
	// opens automatically is marked read while the scan is still running.
	//
	// Guarded by mu.
	backwardsEpoch map[domain.PeerIdentity]peerEpochs

	// unreadIDs is the set of unseen incoming message ids per peer, and
	// RouterPeerState.Unread is its size. A SET rather than a counter because
	// the two things that feed it — a SQL read and the event stream — cannot
	// be ordered against each other: the database is ahead of the events, so
	// the same message appears in both. Adding an id twice changes nothing,
	// which makes the badge independent of who saw the message first.
	// Guarded by mu.
	unreadIDs map[domain.PeerIdentity]map[domain.MessageID]struct{}

	// pendingPreviewRepair holds peers whose sidebar row could not be placed
	// in the arrival order and whose immediate re-read of the store failed
	// too. The value is the attempts left, and the sweep that drains it is
	// the one the delete path already runs — see retryPendingPreviewRepair.
	//
	// It exists because there is no other way back to such a row. Reopening
	// the message id in seenMessageIDs looks like one and is not: the header
	// pass that would rediscover it runs ONCE per process (pollHealth is
	// deferred from initializeFromDB), and the network cannot re-announce the
	// message either — a re-delivery is a duplicate to the node, which stores
	// nothing and publishes nothing. Without this queue a database that comes
	// back a few seconds too late leaves the wrong last message on the row
	// until the user opens the conversation, another message arrives, or the
	// app restarts.
	// Guarded by mu.
	pendingPreviewRepair map[domain.PeerIdentity]previewRepairEntry
	// previewRepairToken hands each queued repair a number, so a sweep can
	// tell "the request I answered" from "a request that arrived while I was
	// reading". Guarded by mu.
	previewRepairToken uint64

	// pendingDeleteReconcile holds peers whose post-deletion reconciliation
	// did not land: a transient chatlog error, or an answer the event path
	// kept overtaking. Nothing else re-reads a peer's history, so without
	// this the sidebar would quote the deleted message until the next launch.
	// Drained by the delete sweep. Guarded by mu.
	pendingDeleteReconcile map[domain.PeerIdentity]int

	// peerRefreshMu serializes recomputation per peer. The revision alone
	// cannot order two readers that started together: both would see the
	// same revision, and the slower query — holding the older answer — would
	// land last. Two deletions of two messages in one conversation are
	// exactly that case, and the UI runs each in its own goroutine.
	// The map itself is guarded by mu; the mutexes inside it are held across
	// SQL I/O and must never be taken while mu is held.
	peerRefreshMu map[domain.PeerIdentity]*sync.Mutex

	mu             sync.RWMutex
	activePeer     domain.PeerIdentity
	peerClicked    bool
	peers          map[domain.PeerIdentity]*RouterPeerState
	peerOrder      []domain.PeerIdentity
	activeMessages []DirectMessage
	cache          *ConversationCache
	sendStatus     string
	peerSendStatus struct {
		peer domain.PeerIdentity
		text string
	}
	seenMessageIDs    map[string]messageGate
	seenSinceSweep    int
	seenCompacting    bool
	seenRevision      uint64
	seenInvalidations atomic.Uint64
	seenDeletes       atomic.Int64
	seenSerial        uint64
	peerGen           map[domain.PeerIdentity]uint64 // bumped by RemovePeer; goroutines compare to detect stale sends
	initialSynced     bool
	// replayingStartup is true while the startup buffer is being drained. It
	// suppresses the notification SOUND only: history is not news. The unread
	// badge is deliberately NOT suppressed — it is a set of ids, so a message
	// the startup read also reported costs nothing, while skipping the replay
	// loses every message stored after that read.
	replayingStartup bool

	// startupComplete gates ebus message/receipt handlers. While false,
	// events are buffered in startupEventBuf. Set to true after runStartup
	// finishes replaying buffered events — all subsequent ebus events are
	// processed as live.
	startupComplete bool
	startupEventBuf []protocol.LocalChangeEvent
	startupDropped  int

	// snapGen is a monotonic counter bumped inside notify() under r.mu.Lock.
	// Each generation corresponds to a fresh snapshot stored in snapCache.
	// The UI goroutine (via Snapshot()) reads snapCache lock-free — it never
	// acquires r.mu, so writers cannot starve the UI.
	snapGen   atomic.Uint64
	snapCache atomic.Pointer[routerSnapshotCache]

	// Cached snapshot halves. notify() refreshes ONLY the half whose
	// domain actually changed and recomposes RouterSnapshot from both,
	// so a status-only update (UIEventStatusUpdated — e.g. the 1s
	// resource sample, peer-health deltas, aggregate counters) never
	// re-copies the DM data (peers / activeMessages), and a DM update
	// (messages / sidebar) never re-deep-copies the NodeStatus
	// (PeerHealth slice + maps). Both halves are immutable once built;
	// composeSnapshotLocked shares their backing arrays across snapshots
	// (a refresh allocates a NEW half, leaving older snapshots' arrays
	// untouched), so the lock-free reader contract holds without the
	// previous full deep copy on every notify. Guarded by r.mu.
	cachedDMPart dmSnapshotPart
	cachedNS     NodeStatus

	// dmGen counts rebuilds of cachedDMPart and is surfaced as
	// RouterSnapshot.DMGeneration. It is bumped INSIDE buildDMPartLocked
	// rather than at the two assignment sites, because that function is the
	// only producer of a DM half: a new half therefore cannot reach
	// cachedDMPart without moving the counter. The remaining asymmetry is
	// the harmless one — a buildDMPartLocked result that is discarded would
	// bump without a content change, costing a consumer one redundant
	// rebuild, whereas a silent content change would let a consumer keep a
	// cache describing messages that no longer exist. Guarded by r.mu, like
	// the cache it describes.
	dmGen uint64

	uiEvents        chan UIEvent
	uiOverflowCount atomic.Int64  // number of active retry goroutines in notify()
	startupDone     chan struct{} // closed after runStartup completes; used by external waiters

	// convDeleteRetry holds the outgoing barrier of a wipe in progress:
	// one reservation per peer, latched synchronously by
	// BeginConversationDelete so a send cannot slip in between the click
	// and the wipe, released by CompleteConversationDelete — or by the
	// delete sweep, if the goroutine that owned it never came back. It
	// schedules nothing: the peer's half is N ordinary delete intents.
	// See dm_router_conversation_delete.go.
	convDeleteRetry *conversationDeleteRetryState

	// composerTurns keeps the order the composer sent in: a send to a
	// recipient (SendMessageAsync, a file announce) takes its turn when it
	// is called and runs only after every earlier one to that recipient,
	// whatever each of them waits for. See dm_router_send_order.go.
	composerTurns recipientTurns

	// withdrawals are the delivery withdrawals a deletion could not
	// complete. Until one succeeds the node still holds the payload of a
	// deleted message, kept off the wire only by the freeze, and no later
	// deletion can name it because the row is gone. Retried by the delete
	// sweep. See delivery_withdrawal.go.
	withdrawals *withdrawalBacklog

	// recovery is the §4.10 decrypt-recovery subsystem
	// (dm_router_recovery.go). Immutable after NewDMRouter; its mutable
	// state sits behind the manager's own mutex and the chatlog.
	recovery *recoveryManager

	// wipeTombstones records message IDs the bulk wipe just removed
	// from chatlog so a delayed re-delivery of the same encrypted
	// envelope cannot resurrect a row the user thought they had wiped.
	// Entries expire on a TTL (wipeTombstoneTTL); the wipeTombstoneReaperLoop
	// goroutine launched from Start() prunes stale entries.
	wipeTombstones *wipeTombstoneSet
	inboundWipes   inboundWipeCache
	// beforeDropDeleteIntentForTest runs between the ack handler's read of a
	// request and its attempt to retire it. Production leaves it nil; a test
	// installs it to occupy that window, which is the only way to reach the
	// state where the row is retired by somebody else while an answer for it is
	// in flight.
	beforeDropDeleteIntentForTest func()

	// deleteCheckpoint coalesces the WAL truncations that follow
	// deletions. A thread wipe reaches this node as one message_delete
	// per message, and a truncation per row would run for hours on a
	// long thread; see delete_checkpoint.go.
	deleteCheckpoint *deleteCheckpointer

	// dispatchControlDeleteFn is a test-only override for the
	// dispatchMessageDelete wire path. When non-nil, dispatchMessageDelete
	// invokes this function instead of building a payload and calling
	// r.client.SendControlMessage. Production code leaves this nil and
	// runs the real dispatch. Tests that need to count dispatches or
	// avoid the rpc/identity stack assign a counter here.
	dispatchControlDeleteFn func(ctx context.Context, peer domain.PeerIdentity, target domain.MessageID) error

	// peerReachableFn is a test-only override for the reachability
	// lookup behind peerReachable. Production code leaves it nil and
	// reads the status monitor's snapshot; tests that need to place a
	// peer offline without standing up the status monitor assign a
	// predicate here.
	peerReachableFn func(peer domain.PeerIdentity) bool

	// dispatchControlConversationDeleteFn is a test-only override for
	// the dispatchConversationDelete wire path. Mirrors
	// dispatchControlDeleteFn, for the wipe path.
	// Production code leaves this nil and runs the real dispatch.
	dispatchControlConversationDeleteFn func(ctx context.Context, peer domain.PeerIdentity, requestID domain.ConversationDeleteRequestID) error

	// dispatchControlConversationDeleteAckFn is the same seam for the ANSWER.
	// A test that drives a request through the real inbound handler needs to
	// read what went back without standing up the rpc/identity stack — and the
	// answer is half of the contract, so a test that could not see it would be
	// testing the easy half.
	dispatchControlConversationDeleteAckFn func(ctx context.Context, peer domain.PeerIdentity, ack domain.ConversationDeleteAckPayload) error

	// reader is what the UI last reported about the reader of the open
	// conversation — whether what arrives lands on screen, and where the
	// unread divider goes. See dm_router_reader.go. Guarded by mu.
	reader           openReader
	readerBackground bool // window lacks focus; protected by mu

	// markConversationSeenFn is a test-only override for the seen-receipt
	// RPC. Production code leaves it nil and calls the client.
	markConversationSeenFn func(ctx context.Context, peer domain.PeerIdentity, batch []DirectMessage) error

	// Pending UI widget actions (Gio widgets are NOT thread-safe).
	pendingScrollToEnd     bool
	pendingComposerRestore []ComposerRestore
	pendingRecipientText   domain.PeerIdentity
}

// routerSnapshotCache holds a pre-built snapshot and the generation at which
// it was captured. Only the UI goroutine reads and writes the atomic pointer,
// so no additional synchronization is needed between snapshot consumers.
type routerSnapshotCache struct {
	contentPending bool
	gen            uint64
	snap           RouterSnapshot
}

// dmSnapshotPart caches the EXPENSIVE DMRouter-owned collections of a
// RouterSnapshot — the sidebar peers map, the peer order, and the active
// conversation messages. These change only on DM-data events (messages /
// sidebar), so status-only notifies (the frequent ones: 1s resource
// sample, 500ms peer-health deltas) reuse them without re-cloning. The
// cheap scalar fields (ActivePeer, PeerClicked, SendStatus, MyAddress)
// are NOT cached here — composeSnapshotLocked reads them live under
// r.mu, so a status notify that flips only sendStatus is reflected
// without touching the collections. Every reference field is freshly
// cloned on refresh (including a per-entry *RouterPeerState clone),
// making the value immutable and safe to share across snapshots.
type dmSnapshotPart struct {
	TotalUnread    int
	Peers          map[domain.PeerIdentity]*RouterPeerState
	PeerOrder      []domain.PeerIdentity
	ActiveMessages []DirectMessage
}

// ComposerRestore carries an unsent message back to the UI after a send
// failed, so the desktop can surface it as a retriable "not sent" entry.
type ComposerRestore struct {
	Peer    domain.PeerIdentity
	Body    string
	ReplyTo domain.MessageID
	// Epoch is OutgoingDM.ComposerEpoch echoed back verbatim: the UI's per-peer
	// forget-epoch captured when the composer dispatched this send. The UI drops
	// the restore if the peer's epoch has since advanced (contact removed).
	Epoch uint64
}

// PendingActions holds deferred widget mutations that must be applied
// on the UI goroutine (Gio widgets are NOT thread-safe).
type PendingActions struct {
	// ScrollToEnd: the router has taken the reader to the end of the open
	// conversation — it was opened, or clicked again with unread messages
	// below the reader — and already counts them as there. It is the user's
	// newest act on this screen, so the UI follows it whatever else holds
	// the list. The user's own send asks nothing here: the composer shows the
	// end itself, the moment send is pressed.
	ScrollToEnd     bool
	ComposerRestore []ComposerRestore
	RecipientText   domain.PeerIdentity
}

// ErrDMRouterDependencyMissing: NewDMRouter was not given a dependency it
// cannot work without.
var ErrDMRouterDependencyMissing = errors.New("service: dm router dependency missing")

// DMRouterOpts are the router's optional collaborators. A router without
// them still routes messages: no file bridge means no file transfers, no
// event bus means no live updates from the node, no status monitor means
// no node status in the snapshot.
type DMRouterOpts struct {
	FileBridge    *FileTransferBridge
	EventBus      *ebus.Bus
	StatusMonitor NodeStatusProvider
}

// NewDMRouter builds the router of client's conversations. The client is
// required: a nil one fails with ErrDMRouterDependencyMissing. The
// protection of every message is decided by the client's protection gate
// (DMCrypto), which every send path shares, not by the router.
func NewDMRouter(client *DesktopClient, opts DMRouterOpts) (*DMRouter, error) {
	if missingDependency(client) {
		return nil, fmt.Errorf("%w: client", ErrDMRouterDependencyMissing)
	}
	r := &DMRouter{
		client:          client,
		fileBridge:      opts.FileBridge,
		eventBus:        opts.EventBus,
		statusMonitor:   opts.StatusMonitor,
		peers:           make(map[domain.PeerIdentity]*RouterPeerState),
		peerOrder:       make([]domain.PeerIdentity, 0),
		seenMessageIDs:  make(map[string]messageGate),
		peerGen:         make(map[domain.PeerIdentity]uint64),
		backwardsEpoch:  make(map[domain.PeerIdentity]peerEpochs),
		fileOpMu:        make(map[domain.PeerIdentity]*sync.Mutex),
		cache:           NewConversationCache(),
		uiEvents:        make(chan UIEvent, 32),
		startupDone:     make(chan struct{}),
		presenceClock:   time.Now,
		convDeleteRetry: newConversationDeleteRetryState(),
		withdrawals:     newWithdrawalBacklog(),
	}
	// Resolved lazily: the chatlog store outlives the router but is not
	// necessarily open yet here, and a nil captured now would quietly
	// turn every answered wipe back into in-memory-only state.
	// The refusal set is the client's: it guards the door into the
	// chatlog, and it is loaded before the node starts. The router reads
	// and writes the same set.
	r.wipeTombstones = client.wipeTombstones
	r.removals = client.removals
	r.deleteCheckpoint = newDeleteCheckpointer(
		func() *chatlog.Store {
			if r.client.chatlog == nil {
				return nil
			}
			return r.client.chatlog.Store()
		},
		r.opContext,
	)
	// The §4.10 decrypt-recovery subsystem: the manager owns the durable
	// jobs, and every DMCrypto decrypt path reports through the hook. Set
	// before Start(), so no decrypt can race the wiring.
	r.recovery = newRecoveryManager(r)
	if client.localNode != nil {
		r.deliveryStopper = client.localNode
	}
	outbox, err := r.newRouterOutbox()
	if err != nil {
		return nil, err
	}
	r.outbox = outbox
	if client.dm != nil {
		client.dm.onDecryptFailure = r.recovery.Report
		client.dm.onDecryptSuccess = r.recovery.noteDecryptedIncoming
		client.dm.onSendSuccess = r.recovery.noteOutgoingSent
	}
	// Seed snapCache so Snapshot() returns a valid (though minimal) state
	// immediately. Without this, the first frames after Start() render an
	// all-zero RouterSnapshot until runStartup completes asynchronously.
	r.snapCache.Store(&routerSnapshotCache{
		gen:  0,
		snap: r.buildSnapshotLocked(0),
	})
	return r, nil
}

// missingDependency reports a dependency that is nil, including a nil
// pointer, map, func or channel held by an interface: such a value passes
// a plain nil comparison and fails only at its first use.
func missingDependency(dependency any) bool {
	if dependency == nil {
		return true
	}
	value := reflect.ValueOf(dependency)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Func, reflect.Chan, reflect.Slice, reflect.Interface:
		return value.IsNil()
	default:
		return false
	}
}

func (r *DMRouter) Subscribe() <-chan UIEvent {
	return r.uiEvents
}

// Snapshot returns the latest immutable state snapshot. Completely
// lock-free — the snapshot is built by writers (under their Lock hold)
// and stored via atomic.Pointer, so the UI goroutine never competes
// for r.mu. This eliminates the RWMutex writer-preference starvation
// that caused permanent UI freezes during ebus event bursts.
//
// CacheReady is recomputed on every call because ConversationCache
// state is guarded by its own mutex, independent of DMRouter mutations.
func (r *DMRouter) Snapshot() RouterSnapshot {
	cached := r.snapCache.Load()
	if cached == nil {
		return RouterSnapshot{}
	}
	snap := cached.snap
	snap.CacheReady = !cached.contentPending && !snap.ActivePeer.IsZero() && r.cache.MatchesPeer(snap.ActivePeer)
	return snap
}

func (r *DMRouter) ConsumePendingActions() PendingActions {
	r.mu.Lock()
	pa := PendingActions{
		ScrollToEnd:     r.pendingScrollToEnd,
		ComposerRestore: r.pendingComposerRestore,
		RecipientText:   r.pendingRecipientText,
	}
	r.pendingScrollToEnd = false
	r.pendingComposerRestore = nil
	r.pendingRecipientText = domain.PeerIdentity{}
	r.mu.Unlock()
	return pa
}

func (r *DMRouter) SelectPeer(peerAddress domain.PeerIdentity) {
	r.selectPeerCore(peerAddress, true)
}

// AutoSelectPeer selects a peer programmatically (e.g. startup, UI fallback).
// When the peer changes, behaves identically to SelectPeer: optimistic
// unread clear, loadConversation, doMarkSeen, rollback on failure.
// When the peer is the same (re-selection), it is a true no-op: no state
// mutations, no unread clear, no doMarkSeen, no UI events, no goroutines.
// SelectPeer differs: same-peer re-click retries a failed load (cache miss)
// or, when Unread > 0, takes the reader to the end and marks the conversation
// seen (a stuck badge after rollback, or messages waiting below a reader
// scrolled up).
func (r *DMRouter) AutoSelectPeer(peerAddress domain.PeerIdentity) {
	r.selectPeerCore(peerAddress, false)
}

// SetStartupAutoSelect enables or disables opening the first
// conversation during startup (initializeFromDB). Call before Start.
// Disabled by the desktop app on Android, whose single-pane layout must
// come up on the contact list — see noStartupAutoSelect.
func (r *DMRouter) SetStartupAutoSelect(enabled bool) {
	r.mu.Lock()
	r.noStartupAutoSelect = !enabled
	r.mu.Unlock()
}

// DeselectPeer clears the active conversation without selecting another
// one — the compact (single-pane) layout calls it when navigating back
// from an open chat to the contact list. After it returns no chat is on
// screen, so peerClicked is reset: incoming messages must accumulate
// unread badges again instead of being auto-marked seen for a
// conversation nobody is looking at. No-op when nothing is selected.
func (r *DMRouter) DeselectPeer() {
	r.mu.Lock()
	if r.activePeer.IsZero() {
		r.mu.Unlock()
		return
	}
	r.activePeer = domain.PeerIdentity{}
	r.peerClicked = false
	r.reader = noReader()
	// Clear the stale conversation immediately so a later frame never
	// renders the previous peer's messages without its header — same
	// rule as the peer-switch branch in selectPeerCore.
	r.activeMessages = nil
	r.mu.Unlock()

	r.notify(UIEventMessagesUpdated)
	r.notify(UIEventSidebarUpdated)
}

// ErrRouterShuttingDown is returned by send entry points once
// ShutdownDrain has closed the operation gate: the process is exiting
// and sqlite is about to close, so accepting new sends would either
// lose them or write to a closed database.
var ErrRouterShuttingDown = errors.New("dm_router: shutting down")

// beginOp registers a chatlog-touching operation with the shutdown
// tracker. It returns false once ShutdownDrain has closed the gate — the
// caller must skip the operation entirely (the app is exiting; sqlite is
// about to close). The Add happens under opMu so it can never interleave
// with ShutdownDrain's close-then-Wait sequence.
func (r *DMRouter) beginOp() bool {
	r.opMu.RLock()
	defer r.opMu.RUnlock()
	if r.opClosed {
		return false
	}
	r.inflight.Add(1)
	return true
}

// endOp releases a slot taken by beginOp.
func (r *DMRouter) endOp() { r.inflight.Done() }

// beginSendOp is beginOp for OUTBOUND sends (text / file announce).
// Sends have their own earlier gate (sendsClosed) and counter (sendOps)
// because the shutdown sequence drains them while the node is still up —
// a send drained after node cancellation could only fail. Registered in
// both counters so the final ShutdownDrain covers them too.
func (r *DMRouter) beginSendOp() bool {
	r.opMu.RLock()
	defer r.opMu.RUnlock()
	if r.opClosed || r.sendsClosed {
		return false
	}
	r.inflight.Add(1)
	r.sendOps.Add(1)
	return true
}

// endSendOp releases a slot taken by beginSendOp.
func (r *DMRouter) endSendOp() {
	r.sendOps.Done()
	r.inflight.Done()
}

// DrainSends closes the send gate (new SendMessage / file announces are
// refused with ErrRouterShuttingDown) and waits — bounded — for sends
// already in flight to finish. Called while the node is STILL RUNNING so
// those sends can reach the wire; the rest of the router keeps working
// until ShutdownDrain.
func (r *DMRouter) DrainSends(timeout time.Duration) bool {
	r.opMu.Lock()
	r.sendsClosed = true
	r.opMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.sendsDone.wait(ctx, r.sendOps.Wait)
}

// StopLoops cancels the long-lived retry/reaper loops and waits —
// bounded — for them to exit. Runs BEFORE the event-bus drain in the
// shutdown sequence: the delete/conversation retry loops publish
// terminal outcomes to the bus, so cancelling them only later (in
// ShutdownDrain, after the bus is gone) would silently drop those
// events. Does not touch the operation gates — the router keeps
// accepting handler work until ShutdownDrain.
func (r *DMRouter) StopLoops(timeout time.Duration) bool {
	if r.loopCancel != nil {
		r.loopCancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return r.loopsDone.wait(ctx, r.loopOps.Wait)
}

// ShutdownDrain stops the router for process exit: it closes the
// operation gate (no new tracked work can start), cancels the long-lived
// retry/reaper loops, and waits — bounded by timeout — for everything
// already in flight to finish. Reports whether the drain completed.
// Part of the shutdown ordering documented in desktop.Run: UI-side
// sends → router drain → ebus shutdown → node stop → chatlog close.
func (r *DMRouter) ShutdownDrain(timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	r.opMu.Lock()
	r.opClosed = true
	r.opMu.Unlock()
	if r.loopCancel != nil {
		r.loopCancel()
	}
	if r.opCancel != nil {
		defer r.opCancel()
	}

	// A deletion still in flight can request another checkpoint. Close the
	// checkpointer only after all such writers have joined. The caller must
	// retain the database on timeout and can rejoin on a later Close.
	if !r.opsDone.wait(ctx, r.inflight.Wait) {
		return false
	}
	return r.deleteCheckpoint.stopWithin(ctx)
}

// selectPeerCore shares logic for SelectPeer and AutoSelectPeer.
// Both paths clear the unread badge optimistically and open the conversation:
// it is shown from its end, so the load that carries out the open reads
// everything in it.
// userClicked affects retry behaviour on same-peer re-selection:
//   - cache miss → retries loadConversation, which carries out the open
//   - cache valid, Unread > 0 → scrolls the reader to the end and marks the
//     conversation seen: either a stuck badge after a rollback, or messages
//     that arrived below a reader scrolled further up (dm_router_reader.go)
//   - cache valid, Unread == 0 → true no-op
//
// Programmatic re-selection (AutoSelectPeer) of the same peer is always
// a true no-op regardless of cache or unread state.
func (r *DMRouter) selectPeerCore(peerAddress domain.PeerIdentity, userClicked bool) {
	peerAddress = normalizePeer(peerAddress)
	r.mu.Lock()
	changed := r.activePeer != peerAddress
	needLoad := changed
	needRetryMark := false
	if !changed && userClicked && (r.reader.contentPending || !r.cache.MatchesPeer(peerAddress)) {
		// A warm cache may belong to a previous visit whose rows are no longer on screen.
		// Treat as needing a fresh load. Only for explicit clicks —
		// programmatic re-selection of the same peer is a true no-op.
		needLoad = true
	}
	if !changed && !needLoad && userClicked {
		// Cache is valid but check if unread badge is stuck (e.g. after
		// restorePeerUnread rolled back a failed doMarkSeen). Explicit
		// user re-click must retry clearing the badge.
		if ps, ok := r.peers[peerAddress]; ok && ps.Unread > 0 {
			needRetryMark = true
		}
	}

	if !changed && !needLoad && !needRetryMark {
		// True no-op: same peer, cache valid, no stuck badge.
		// No state mutations, no unread clear, no doMarkSeen, no UI events.
		r.mu.Unlock()
		return
	}

	// Past the no-op guard — we are either switching peers or retrying
	// a failed load. Commit state changes.
	r.activePeer = peerAddress
	r.peerClicked = true // the conversation is on screen, opened at its end
	if changed {
		// Clear stale messages immediately so the UI never renders
		// the previous peer's conversation under the new header.
		r.activeMessages = nil
	}

	// Snapshot the unread set so it can be restored if the background
	// doMarkSeen fails (optimistic clear with rollback).
	oldUnread := r.unreadSnapshotLocked(peerAddress)
	switch {
	case changed:
		// A conversation is shown from its end when it opens, and the
		// badge it had is where its unread divider goes. The end is asked
		// for now, not only by the load: whatever puts the conversation on
		// screen before the load lands — a receipt publishing a warm cache —
		// has to lay it out from the end too.
		r.reader = openReaderFor(oldUnread)
		r.requestScrollToEndLocked()
	case needLoad:
		// The same conversation, whose earlier load failed: this load is
		// the one that brings it onto the screen.
		r.reader.atEnd = true
		r.reader.unreadAtOpen = oldUnread
		r.reader.awaitingOpenLoad = true
		r.reader.contentPending = true
		r.reader.readWhileOpening = nil
		r.requestScrollToEndLocked()
	case needRetryMark:
		// A click on the conversation already open, with messages waiting
		// below the reader: that is the reader asking to go down to them.
		// Marking them read without showing them would send receipts for
		// messages still off screen.
		r.reader.atEnd = true
		r.requestScrollToEndLocked()
	}
	// And the backwards counters as they are BEFORE the optimistic clear
	// below, so the load that follows is judged against the conversation the
	// user asked for, not against the state this selection is about to
	// create.
	epochAtSelect := r.backwardsEpoch[peerAddress]
	// Optimistically clear the unread badge so the UI updates instantly.
	// If the background goroutine fails, the badge is restored to oldUnread.
	// In the same section that set the open up: a reader report landing in
	// between would find the open pending and give the badge back
	// (cancelPendingOpenLocked), and a clear after it would take it away
	// again with nothing left to read it.
	if !r.readerBackground {
		r.clearUnreadLocked(peerAddress)
	} else {
		r.reader.awaitingOpenLoad = false
	}
	r.mu.Unlock()

	// Notify synchronously so the UI re-renders with cleared messages
	// and cleared unread badge before the background load starts.
	if changed {
		r.notify(UIEventMessagesUpdated)
	}
	r.notify(UIEventSidebarUpdated)

	label := "SelectPeer"
	if !userClicked {
		label = "AutoSelectPeer"
	}
	if !r.beginOp() {
		return
	}
	go func() {
		defer r.endOp()
		defer recoverLog(label)
		if !needLoad {
			if !r.doMarkSeen(peerAddress) {
				r.putBadgeBack(peerAddress, oldUnread)
			}
			r.notify(UIEventMessagesUpdated)
			return
		}
		// The load that carries out the open reads the conversation
		// (loadConversation) — this one, or another that landed first, or
		// none if the reader started scrolling before any did. Reading it
		// again here would send a second receipt, or receipts for a reader
		// who is not at the end.
		if !r.loadConversation(peerAddress, epochAtSelect) {
			r.putBadgeBack(peerAddress, oldUnread)
			return
		}
		r.notify(UIEventMessagesUpdated)
	}()
}

// SendMessageAsync is the composer's send: it queues a text DM to the peer
// and returns before anything is sealed. Returns
// ErrConversationDeleteInflight when an in-progress wipe
// is pending for this peer — the caller (UI) maps it to a
// "wipe in progress" hint instead of letting the new outgoing
// message reach the peer's chatlog after the peer's wipe ran (which
// would leave the row gone on the receiver and present on the sender
// after the eventual ack).
//
// acquireSendIfNoPending atomically checks the barrier AND increments
// the in-flight counter under one mutex hold. The counter is released
// in the send goroutine (defer) so CompleteConversationDelete's drain
// wait sees the slot disappear once the send actually finishes.
// Without the atomic acquire, a separate has() check could observe
// "no pending" and the send goroutine could land in chatlog AFTER
// BeginConversationDelete reserved the barrier, expanding scope past
// the thread the sender wiped.
//
// Unlike SendMessage it waits, outside the barrier, for the resolution of
// a contact nothing is known about: the author is not waiting on a reply,
// and a first message to a reachable contact then leaves under the layer
// at once instead of showing "awaiting key" for the moment the lookup
// takes.
//
// The order of the calls is the order the messages are sent in: each takes
// its turn among the composer's sends to the recipient here, before the
// goroutine starts, and waits for it — outside the barrier too — before it
// waits for the contact or seals (dm_router_send_order.go).
func (r *DMRouter) SendMessageAsync(to domain.PeerIdentity, msg domain.OutgoingDM) error {
	if r.client.UserBlocks().Contains(to) {
		return blocklist.ErrBlocked
	}
	to = normalizePeer(to)

	if !r.convDeleteRetry.acquireSendIfNoPending(to) {
		return ErrConversationDeleteInflight
	}

	// The whole stamp, not just the lifecycle generation: a send is slow
	// enough for the conversation to be wiped underneath it, and the echo
	// arriving afterwards must not undo that. See applyOwnSentMessage.
	stampBeforeSend := r.peerStampOf(to)

	r.setSendStatusNotify("sending…")

	if !r.beginSendOp() {
		r.convDeleteRetry.releaseSend(to)
		return ErrRouterShuttingDown
	}
	turn := r.composerTurns.take(to)
	msg = r.stampedWhenSent(msg)
	go func() {
		defer r.endSendOp()
		defer recoverLog("SendMessageAsync")
		defer turn.leave()
		slot := sendSlot{router: r, peer: to, held: true}
		defer slot.release()

		var sent *DirectMessage
		err := r.awaitComposerTurnOutsideBarrier(&slot, stampBeforeSend, turn)
		// A message the author chose to send without the layer goes
		// classic whatever the contact's resolution answers.
		if err == nil && !msg.WithoutLayer {
			_, err = r.awaitLayerKeyOutsideBarrier(&slot, stampBeforeSend)
		}
		if err == nil {
			ctx, cancel := context.WithTimeout(r.opContext(), sendTimeout)
			sent, err = r.client.SendDirectMessage(ctx, to, msg)
			cancel()
		}

		// The quoted message can vanish between composing and sending:
		// the peer deletes it (single message_delete or a full
		// conversation wipe) while the reply is still sitting in the
		// editor. The UI drops the stale quote as soon as the deletion
		// reaches its snapshot (Window.dropStaleReply), but a send
		// dispatched inside that same window still carries the dead
		// reference and fails reply-reference validation. Degrade to a
		// plain send instead of surfacing "send failed" for a message
		// the user can no longer even see — matching what they would
		// have gotten had they pressed send a frame later.
		//
		// The sentinel only proves the reference is ABSENT, not that it
		// was deleted (see ErrReplyToNotFound). Reading absence as
		// deleted-mid-compose is sound HERE because this router is the
		// composer entry point: ReplyTo provenance is a message bubble
		// the user clicked in this very conversation, so a never-valid
		// or cross-conversation ID can only mean a UI bug — logged at
		// warn below so it cannot hide, but not worth failing the
		// user's message over. Direct DesktopClient/SDK/RPC callers
		// bypass this path and still get the validation error verbatim.
		// A chatlog lookup FAILURE is a distinct error (not the
		// sentinel), so a broken DB keeps failing loudly here too.
		//
		// msg itself is stripped (not a copy) so everything downstream
		// of the retry — the TopicMessageSent publish included —
		// describes the message actually sent, without a phantom
		// ReplyTo.
		if err != nil && msg.ReplyTo != "" && errors.Is(err, ErrReplyToNotFound) {
			log.Warn().
				Str("peer", to.String()).
				Str("reply_to", string(msg.ReplyTo)).
				Msg("dm_router: reply_to absent at send time (deleted while composing?), resending without quote")
			msg.ReplyTo = ""
			ctx, cancel := context.WithTimeout(r.opContext(), sendTimeout)
			sent, err = r.client.SendDirectMessage(ctx, to, msg)
			cancel()
		}

		r.finishOwnSend(to, msg, stampBeforeSend, sent, err)
	}()
	return nil
}

// QueuedMessage is what a send that answers at once tells its caller: the
// message's id, the moment it was composed at, and whether it was handed
// on for delivery or waits for the recipient's layer key.
type QueuedMessage struct {
	ID         domain.MessageID
	CreatedAt  time.Time
	Protection domain.SendProtectionOutcome
}

// errSendEchoWithoutOutcome — a send succeeded but its echo does not say
// whether the message was handed on or held: a fault of the send path, not
// an answer to pass on.
var errSendEchoWithoutOutcome = errors.New("service: the send's echo carries no outcome")

// SendMessage sends a text DM to the peer within ctx and answers once the
// message is either handed on for delivery or held for the recipient's
// layer key: the send of the RPC, which reports the message's id and its
// outcome. It never waits for the recipient's resolution — a message that
// would is held, and the queue resolves the contact and sends it — so the
// request it answers is not kept open by the network.
//
// The conversation barrier is the composer's: ErrConversationDeleteInflight
// while a wipe of the conversation is pending. A quoted message that is not
// in the conversation is the caller's error (ErrReplyToNotFound), not
// degraded as for the composer.
func (r *DMRouter) SendMessage(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (QueuedMessage, error) {
	if r.client.UserBlocks().Contains(to) {
		return QueuedMessage{}, blocklist.ErrBlocked
	}
	to = normalizePeer(to)
	if !r.convDeleteRetry.acquireSendIfNoPending(to) {
		return QueuedMessage{}, ErrConversationDeleteInflight
	}
	stampBeforeSend := r.peerStampOf(to)
	if !r.beginSendOp() {
		r.convDeleteRetry.releaseSend(to)
		return QueuedMessage{}, ErrRouterShuttingDown
	}
	defer r.endSendOp()
	slot := sendSlot{router: r, peer: to, held: true}
	defer slot.release()

	sent, err := r.client.SendDirectMessage(ctx, to, msg)
	r.finishOwnSend(to, msg, stampBeforeSend, sent, err)
	if err != nil {
		return QueuedMessage{}, err
	}
	return queuedMessageOf(sent)
}

// queuedMessageOf is the answer of a send from its echo.
func queuedMessageOf(sent *DirectMessage) (QueuedMessage, error) {
	if sent == nil {
		return QueuedMessage{}, errSendEchoWithoutOutcome
	}
	outcome, known := sent.SendOutcome.Get()
	if !known {
		return QueuedMessage{}, fmt.Errorf("%w: message %s", errSendEchoWithoutOutcome, logID(sent.ID))
	}
	return QueuedMessage{ID: domain.MessageID(sent.ID), CreatedAt: sent.Timestamp, Protection: outcome}, nil
}

// finishOwnSend shows the outcome of a send of the composer or the RPC: the
// status line, the conversation and the events. A peer removed while the
// send ran is left alone — stale async work must not recreate its sidebar
// entry.
func (r *DMRouter) finishOwnSend(to domain.PeerIdentity, msg domain.OutgoingDM, stampBeforeSend peerStamp, sent *DirectMessage, err error) {
	// The §4.10 established fact fires inside SendDirectMessage via the
	// onSendSuccess chokepoint — every send surface shares it, so no
	// per-caller marking here.
	r.mu.Lock()
	if r.peerGen[to] != stampBeforeSend.gen {
		r.mu.Unlock()
		log.Info().
			Str("peer", to.String()).
			Msg("dm_router: peer removed during in-flight send, discarding result")
		return
	}

	if err != nil {
		// The wording is NOT decided here. A deferred store is not a
		// failed send — "wait a moment" and "this will never work"
		// are different things to tell a user — but which sentence
		// says so, and in which language, belongs to the UI: the
		// error travels on TopicMessageSendFailed and the desktop
		// subscriber replaces this line with a localised one. This
		// stays as the fallback for a runtime with no UI attached.
		r.setSendStatusLocked("send failed: " + err.Error())
		// Hand the unsent text back to the composer to restore for retry
		// (it cleared synchronously at send). Only for composer-originated
		// sends: RPC sends have no composer and headless runtimes never
		// drain PendingActions, so appending there would leak unbounded.
		if msg.FromComposer {
			r.pendingComposerRestore = append(r.pendingComposerRestore, ComposerRestore{Peer: to, Body: msg.Body, ReplyTo: msg.ReplyTo, Epoch: msg.ComposerEpoch})
		}
		r.mu.Unlock()
		r.notify(UIEventStatusUpdated)
		ebus.PublishMessageSendFailed(r.eventBus, ebus.MessageSendFailedResult{
			To:  to,
			Err: err,
		})
		return
	}

	r.setSendStatusLocked(sentStatusText(sent))

	if sent != nil {
		r.placeOwnSentLocked(to, *sent)
	}

	r.mu.Unlock()

	if sent != nil {
		r.applyOwnSentMessage(to, *sent, stampBeforeSend)
	}

	r.notify(UIEventMessagesUpdated)
	r.notify(UIEventSidebarUpdated)
	ebus.PublishMessageSent(r.eventBus, ebus.MessageSentResult{
		To:      to,
		Body:    msg.Body,
		ReplyTo: msg.ReplyTo,
	})
}

// SendFileAnnounce sends a file_announce DM and registers the sender-side
// file mapping. File transfer orchestration (prepare → send → commit/rollback)
// is delegated to FileTransferBridge; DMRouter handles only the peerGen
// stale-send guard and UI state updates.
//
// ctx is the caller's request: one that has already ended starts no send.
// The send itself runs on the router's operation context — it outlives the
// request it was accepted for.
func (r *DMRouter) SendFileAnnounce(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM, meta domain.FileAnnouncePayload, onAsyncFailure func()) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("file announce: %w", err)
	}
	return r.sendFileAnnounceWithBaseline(to, msg, meta, onAsyncFailure, nil, nil)
}

// AdmitRawDirectMessage is asked before a raw frame of the dm topic is
// stored for the RPC's sendMessage and importMessage: an envelope of this
// identity that the contact's post-quantum requirement forbids is refused
// with ErrClassicRefusedForRequiredLayer, as the send path would refuse to
// seal it.
func (r *DMRouter) AdmitRawDirectMessage(ctx context.Context, ref domain.MessageRef, body string) error {
	return r.client.dm.admitRawOwnEnvelope(ctx, ref, body)
}

// SendFileAnnounceFromComposer is like SendFileAnnounce but pins the removal
// generation the caller captured BEFORE its own slow local work (the desktop
// file import). Guarding against that earlier baseline closes the TOCTOU where
// a contact deleted between the caller's own pre-check and this call would be
// measured against a freshly captured (already bumped) generation and slip
// through, re-importing the identity and re-adding it to the sidebar.
func (r *DMRouter) SendFileAnnounceFromComposer(to domain.PeerIdentity, msg domain.OutgoingDM, meta domain.FileAnnouncePayload, onAsyncFailure func(), baselineGen uint64) error {
	return r.sendFileAnnounceWithBaseline(to, msg, meta, onAsyncFailure, nil, &baselineGen)
}

// SendFileAnnounceFromComposerDone is SendFileAnnounceFromComposer with an
// additional onAsyncSuccess callback, fired after the announce is fully
// settled (chatlog written, TopicFileSent published). Exactly one of
// onAsyncFailure / onAsyncSuccess runs per call that returned nil; a
// non-nil sync return fires neither. The desktop uses the success hook to
// release the picker staging copy of the sent file — the failure path must
// NOT release it because the retry queue re-reads the source path.
func (r *DMRouter) SendFileAnnounceFromComposerDone(to domain.PeerIdentity, msg domain.OutgoingDM, meta domain.FileAnnouncePayload, onAsyncFailure, onAsyncSuccess func(), baselineGen uint64) error {
	return r.sendFileAnnounceWithBaseline(to, msg, meta, onAsyncFailure, onAsyncSuccess, &baselineGen)
}

// sendFileAnnounceWithBaseline is the shared body. baseline, when non-nil, is
// the removal generation to guard against (captured by the caller before its
// own slow work); when nil the current generation is captured here.
func (r *DMRouter) sendFileAnnounceWithBaseline(to domain.PeerIdentity, msg domain.OutgoingDM, meta domain.FileAnnouncePayload, onAsyncFailure, onAsyncSuccess func(), baseline *uint64) error {
	if r.client.UserBlocks().Contains(to) {
		return blocklist.ErrBlocked
	}
	if r.fileBridge == nil {
		return fmt.Errorf("file transfer not available")
	}

	to = normalizePeer(to)

	// Same atomic acquire pattern as SendMessage: barrier check +
	// inflight increment under one mutex hold. PrepareAndSend below
	// runs the heavyweight transfer setup which may stretch into
	// seconds; releasing inflight only when the goroutine returns
	// keeps CompleteConversationDelete's drain wait honest about
	// when this send is actually settled.
	if !r.convDeleteRetry.acquireSendIfNoPending(to) {
		return ErrConversationDeleteInflight
	}

	// The stamp carries the history epoch as well as the lifecycle
	// generation, so the echo can be refused if the conversation is wiped
	// while the announce runs (applyOwnSentMessage). The generation may come
	// from the caller's earlier baseline — see the doc comments above — and
	// that overrides only the generation half; the epoch is this moment's,
	// which is what the echo has to be measured against.
	stampBeforeSend := r.peerStampOf(to)
	if baseline != nil {
		stampBeforeSend.gen = *baseline
	}
	gen := stampBeforeSend.gen

	r.setSendStatusNotify("sending…")

	if !r.beginSendOp() {
		r.convDeleteRetry.releaseSend(to)
		return ErrRouterShuttingDown
	}
	turn := r.composerTurns.take(to)
	msg = r.stampedWhenSent(msg)
	go func() {
		defer r.endSendOp()
		defer recoverLog("SendFileAnnounce")
		defer turn.leave()
		slot := sendSlot{router: r, peer: to, held: true}
		defer slot.release()

		// An announce keeps its place among the composer's messages to the
		// recipient, as a text does; the guards below then read the state
		// the announce actually goes out into.
		if err := r.awaitComposerTurnOutsideBarrier(&slot, stampBeforeSend, turn); err != nil {
			r.abandonFileAnnounce(to, meta, err, onAsyncFailure)
			return
		}

		// Guard BEFORE PrepareAndSend: it performs the actual DM send + chatlog
		// write, which RollbackMapping cannot undo. If the peer was already
		// removed (deleted during the caller's local import, or between the
		// caller's pre-check and here), abandon WITHOUT sending. Same status +
		// ebus ordering as the failure paths below.
		r.mu.RLock()
		stale := r.peerGen[to] != gen
		r.mu.RUnlock()
		if stale {
			// The desktop already imported the file (prepareFileForTransmit) and
			// PrepareAndSend — which owns the normal cleanup — will not run, so
			// remove the now-unreferenced blob here. The caller saw a nil return,
			// so its synchronous-error cleanup path never fires either.
			r.client.RemoveUnreferencedTransmitFile(meta.FileHash)
			r.setSendStatusNotify("file announce cancelled: peer removed")
			ebus.PublishFileSendFailed(r.eventBus, ebus.FileSendFailedResult{
				To:  to,
				Err: fmt.Errorf("peer removed before file announce"),
			})
			if onAsyncFailure != nil {
				onAsyncFailure()
			}
			return
		}

		if _, err := r.awaitLayerKeyOutsideBarrier(&slot, stampBeforeSend); err != nil {
			r.abandonFileAnnounce(to, meta, err, onAsyncFailure)
			return
		}

		ctx, cancel := context.WithTimeout(r.opContext(), sendTimeout)
		defer cancel()

		// Degrade a stale reply reference BEFORE consuming the transmit blob.
		// Unlike the text send (SendMessageAsync), PrepareAndSend cannot be retried
		// in place on ErrReplyToNotFound: its failed attempt runs token.Rollback,
		// which deletes the now-unreferenced blob, so a second call would fail
		// with "file deleted" instead. Every desktop retry re-imports the file
		// but reuses the same stale ReplyTo, so without this pre-check a file
		// whose quoted message was deleted would fail on every retry forever.
		// Strip the quote only when the chatlog DEFINITIVELY reports it absent;
		// a lookup error (broken DB) leaves the quote intact and lets the send
		// fail loudly, matching SendMessageAsync's degrade contract.
		if msg.ReplyTo != "" {
			if gw := r.client.ChatlogGateway(); gw != nil {
				if store := gw.Store(); store != nil {
					if found, lookErr := store.LookupEntryInConversation(r.opContext(), to, domain.MessageID(msg.ReplyTo)); lookErr == nil && !found {
						log.Warn().
							Str("peer", to.String()).
							Str("reply_to", string(msg.ReplyTo)).
							Msg("dm_router: reply_to absent at file announce (deleted while composing?), sending without quote")
						msg.ReplyTo = ""
					}
				}
			}
		}

		sendFn := r.fileBridge.PrepareAndSend
		if r.prepareAndSend != nil {
			sendFn = r.prepareAndSend
		}
		result, err := sendFn(ctx, to, msg, meta)
		if err != nil {
			// Order matters: status + ebus event MUST be published
			// before the callback unblocks the caller. Tests (and any
			// real consumer) treat the callback as the "async failure
			// is settled" signal and immediately read r.sendStatus —
			// firing the callback first would race the status write
			// and surface a stale "sending…" snapshot.
			r.setSendStatusNotify("file announce failed: " + err.Error())
			ebus.PublishFileSendFailed(r.eventBus, ebus.FileSendFailedResult{
				To:  to,
				Err: err,
			})
			if onAsyncFailure != nil {
				onAsyncFailure()
			}
			return
		}

		r.mu.Lock()
		if r.peerGen[to] != gen {
			// Peer was removed while we were sending. The sender mapping
			// is committed but orphaned — clean up only this specific
			// mapping to avoid destroying legitimate transfers for the
			// same peer in a newer generation.
			r.mu.Unlock()
			r.fileBridge.RollbackMappingRef(result.Ref)
			// Same ordering invariant as the err != nil branch above:
			// status + ebus event publish before the callback so a
			// caller waiting on the callback sees the final visible
			// state.
			r.setSendStatusNotify("file announce cancelled: peer removed")
			ebus.PublishFileSendFailed(r.eventBus, ebus.FileSendFailedResult{
				To:     to,
				FileID: result.FileID,
				Err:    fmt.Errorf("peer removed during in-flight file announce"),
			})
			if onAsyncFailure != nil {
				onAsyncFailure()
			}
			log.Info().
				Str("peer", to.String()).
				Str("file_id", string(result.FileID)).
				Msg("dm_router: peer removed after file commit, removed orphaned sender mapping")
			return
		}
		r.setSendStatusLocked(sentStatusText(result.Sent))

		r.placeOwnSentLocked(to, *result.Sent)

		r.mu.Unlock()

		// Under the same guards as any other message: an announce is a send
		// like any other, and the conversation can be wiped while it runs.
		r.applyOwnSentMessage(to, *result.Sent, stampBeforeSend)

		r.notify(UIEventMessagesUpdated)
		r.notify(UIEventSidebarUpdated)
		ebus.PublishFileSent(r.eventBus, ebus.FileSentResult{
			To:     to,
			FileID: result.FileID,
		})
		// Success is settled (same ordering rule as the failure paths:
		// all visible state published before the callback).
		if onAsyncSuccess != nil {
			onAsyncSuccess()
		}
	}()

	return nil
}

// abandonFileAnnounce ends an announce that stopped before PrepareAndSend
// ran — that call owns the cleanup of the blob, so the blob is removed here
// — and reports the failure as every other failed announce does.
func (r *DMRouter) abandonFileAnnounce(to domain.PeerIdentity, meta domain.FileAnnouncePayload, err error, onAsyncFailure func()) {
	r.client.RemoveUnreferencedTransmitFile(meta.FileHash)
	r.setSendStatusNotify("file announce failed: " + err.Error())
	ebus.PublishFileSendFailed(r.eventBus, ebus.FileSendFailedResult{To: to, Err: err})
	if onAsyncFailure != nil {
		onAsyncFailure()
	}
}

// FileBridge returns the file transfer bridge for callers that need
// direct access to file transfer operations (GUI, RPC).
func (r *DMRouter) FileBridge() *FileTransferBridge {
	return r.fileBridge
}

// tryRegisterFileReceive checks if a decrypted message is a file_announce
// from a remote peer and registers the receiver-side mapping if so. Safe to
// call multiple times for the same message — RegisterFileReceive is idempotent.
//
// TopicFileReceived is published ONLY when the receiver-side
// registration succeeded. The contract on subscribers is "a new (or
// re-registered) row appears in AllTransfersSnapshot"; emitting on
// registration failure (malformed payload, no localNode in
// standalone-RPC mode, manager-side validation reject) would
// announce a mapping that never exists and the file tab would
// invalidate for nothing.
//
// Thread safety: called only from the DMRouter event loop (single goroutine)
// or from loadConversation (under router lifecycle). The underlying
// RegisterIncomingFileTransfer → FileTransferManager.RegisterFileReceive is
// protected by its own mutex.
func (r *DMRouter) tryRegisterFileReceive(msg *DirectMessage) {
	if msg == nil || r.fileBridge == nil {
		return
	}
	if msg.Command != domain.DMCommandFileAnnounce || msg.CommandData == "" {
		return
	}
	// Only register for incoming messages (sender is not us).
	if msg.Sender == r.client.Address() {
		return
	}
	if err := r.fileBridge.RegisterIncoming(*msg); err != nil {
		// Bridge has already logged the cause; nothing to publish.
		// AllTransfersSnapshot has no new row to surface.
		return
	}
	ebus.PublishFileReceived(r.eventBus, ebus.FileReceivedResult{
		From:   msg.Sender,
		FileID: domain.FileID(msg.ID),
	})
}

func (r *DMRouter) ActivePeer() domain.PeerIdentity {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.activePeer
}

func (r *DMRouter) MyAddress() domain.PeerIdentity {
	return r.client.Address()
}

// BuildContactLink renders this node's own corsa: contact link (§4.8).
func (r *DMRouter) BuildContactLink() (string, error) {
	return r.client.BuildContactLink()
}

// ResolveIdentity starts (or joins) the on-demand key lookup for target and
// returns its resolution id. Never blocks on the network: progress arrives
// via ebus.TopicIdentityResolutionChanged.
func (r *DMRouter) ResolveIdentity(target domain.PeerIdentity) (string, error) {
	reply, err := r.client.rpc.LocalRequestFrame(protocol.Frame{Type: "resolve_identity", Address: target.String()})
	if err != nil {
		return "", err
	}
	if reply.Type == "error" || reply.Resolution == nil {
		return "", fmt.Errorf("resolve_identity: %s", reply.Error)
	}
	return reply.Resolution.ResolutionID, nil
}

// identitySearchRows is how many results SearchIdentities asks for. The
// window shows fewer (identitySearchMaxRows); the surplus is headroom for
// the rows it merges from its own sources and for one snapshot's worth of
// disagreement about which conversations already exist.
const identitySearchRows = 16

// SearchIdentities returns the identities the node still knows whose
// address contains fragment and which are not already on screen — this
// node's own address, existing conversations, and any additional identities
// the caller lists, such as named contacts without a conversation.
//
// Those exclusions travel WITH the query rather than being applied to the
// answer, because the node is the only party holding the whole set and so
// the only one that can take the smallest matches the caller can actually
// use. Filtering afterwards means the limit bounds the search instead of
// the answer: a fragment whose smallest matches are all existing
// conversations comes back empty while the match the user wanted sits one
// place past the cut. Neither a larger limit nor paging past the discarded
// rows fixes that — both only decide how far away the cut sits, and paging
// pays a walk of the node's set for every page.
//
// It replaced a full copy of the node's identity list travelling in every
// status snapshot. The list was republished per discovered identity and
// filtered in the UI's layout pass; asking per query instead makes the cost
// proportional to how often somebody searches rather than to how many
// identities the node meets, and it means the answer can never offer an
// identity the node has evicted.
//
// Nothing is cached here. The window holds the answer it is drawing and
// re-asks when the query, the node's discovery counter or its own exclusion
// set changes, so a second cache at this level could only add a way for an
// answer to outlive all three — which is exactly what it did: an identity
// learned through a path that does not publish the discovery event left the
// cached answer standing with no way to retire it.
//
// Blocking: it calls the embedded node synchronously. The caller must not
// be a render path — the desktop runs it on its own goroutine and discards
// answers whose query is no longer current.
func (r *DMRouter) SearchIdentities(fragment string, listed ...domain.PeerIdentity) ([]domain.PeerIdentity, error) {
	fragment = strings.TrimSpace(fragment)
	if fragment == "" {
		return nil, nil
	}

	reply, err := r.client.rpc.LocalRequestFrameCtx(r.opContext(), protocol.Frame{
		Type:    "search_identities",
		Query:   fragment,
		Exclude: r.identitySearchExclusions(listed),
		Limit:   identitySearchRows,
	})
	if err != nil {
		return nil, err
	}
	if reply.Type == "error" {
		return nil, fmt.Errorf("search_identities: %s", reply.Error)
	}

	results := make([]domain.PeerIdentity, 0, len(reply.Identities))
	for _, address := range reply.Identities {
		identity := domain.PeerIdentityFromWire(strings.TrimSpace(address))
		if identity.IsZero() {
			continue
		}
		results = append(results, identity)
	}
	return results, nil
}

// identitySearchExclusions is what the search must not offer: this node,
// the router's conversations, and the caller's listed contacts. Built
// before the node call so r.mu is not held across it.
//
// Wire form, because it goes into the frame: the node keys its set by
// address string. The list is the user's own contacts, so it is
// user-scale, and the frame is handed to the embedded node in memory
// rather than serialised.
func (r *DMRouter) identitySearchExclusions(listed []domain.PeerIdentity) []string {
	self := r.client.Address()
	r.mu.Lock()
	excluded := make([]string, 0, max(len(r.peers), len(listed))+1)
	for peer := range r.peers {
		if !peer.IsZero() && peer != self {
			excluded = append(excluded, peer.String())
		}
	}
	for _, peer := range listed {
		if _, ok := r.peers[peer]; !ok && !peer.IsZero() && peer != self {
			excluded = append(excluded, peer.String())
		}
	}
	r.mu.Unlock()

	if !self.IsZero() {
		excluded = append(excluded, self.String())
	}
	return excluded
}

// ImportContactLink verifies and imports a pasted corsa: link, returning
// the imported identity.
func (r *DMRouter) ImportContactLink(raw string) (domain.LocalContactIntentResult, error) {
	return r.client.ImportContactLink(r.opContext(), raw)
}

func (r *DMRouter) SetSendStatus(s string) {
	r.setSendStatusNotify(s)
}

// SetPeerSendStatus shows the short status in the named conversation and the
// status with its recipient identified in any other conversation.
func (r *DMRouter) SetPeerSendStatus(peer domain.PeerIdentity, status, fallback string) {
	r.mu.Lock()
	r.sendStatus = fallback
	r.peerSendStatus.peer = peer
	r.peerSendStatus.text = status
	r.mu.Unlock()
	r.notify(UIEventStatusUpdated)
}

// SetSendStatusIfCurrent atomically replaces sendStatus with replacement
// IFF the current value still equals expected. Returns true on success
// (UIEventStatusUpdated emitted), false otherwise. Used by the
// wipe goroutine to write "wipe request sent"
// without overwriting a terminal status that a fast peer ACK pushed
// through the ebus subscriber first.
func (r *DMRouter) SetSendStatusIfCurrent(expected, replacement string) bool {
	r.mu.Lock()
	if r.sendStatusLocked() != expected {
		r.mu.Unlock()
		return false
	}
	r.setSendStatusLocked(replacement)
	r.mu.Unlock()
	r.notify(UIEventStatusUpdated)
	return true
}

// NotifyStatusChanged is called by NodeStatusMonitor when network state
// changes. It rebuilds the snapshot and emits UIEventStatusUpdated so
// the UI picks up the new NodeStatus.
func (r *DMRouter) NotifyStatusChanged() {
	r.notify(UIEventStatusUpdated)
}

// ErrHistorySweepFailed marks a removal that took the contact out of the
// sidebar, the trust store and the conversation cache, but could not prove
// that its history left the disk with it.
//
// It exists because the two failures a removal can report are not the same
// failure. The first history delete fails BEFORE anything is touched, and
// the contact is still there — the caller must leave its own state alone.
// The final sweep fails at the very end, when the in-memory state is already
// gone: the caller has to finish its own cleanup (drafts, aliases,
// selection) and tell the user that the history may have survived. Callers
// separate the two with errors.Is.
var ErrHistorySweepFailed = errors.New("the history sweep after removing a contact failed")

// RemovePeer deletes an identity from the sidebar, the node's trust store,
// the conversation cache, and all chat history from the local database.
// If the removed identity was active, the selection is cleared so the UI
// shows the placeholder.
//
// Chat history is deleted first; if that fails, the in-memory state remains
// unchanged and the error is returned so the caller can display it.
// Trust store deletion is best-effort: it goes through an RPC to the local
// node, which may be unavailable. A failure is logged but does not prevent
// removal — the sidebar is built from in-memory peers, not from the trust
// store, so the identity will not reappear.
//
// The first return value is true when the removed identity was the active
// one (so the caller can decide what to select next). It is meaningful on
// the ErrHistorySweepFailed path too: by then the contact IS out of the
// sidebar, and the caller still has to pick what to show instead.
func (r *DMRouter) RemovePeer(identity domain.PeerIdentity) (bool, error) {
	identity = normalizePeer(identity)
	id := identity.String()

	// The gate goes up FIRST, before this function waits for anything —
	// the history delete below is disk I/O, the file barrier after it is a
	// lock, and a gate raised later is open for exactly the length of those
	// waits. That window is what a second removal, or a message the node is
	// about to store, walks through.
	// The send queue is stopped FIRST, for the same reason the gate is raised
	// before anything is waited for. The gate stops writes and re-offers; it
	// does not reach the queue, which by then may already hold RESOLVED facts of
	// this conversation — and a pass that read them before the history delete
	// would hand its frame over after it, with the forgetting below only waiting
	// for a frame that has already gone. Stopping it after begin() would leave
	// it open for exactly the length of that wait.
	//
	// Released once the queue is empty; the defer is a net for the error return
	// in between, and the release is idempotent.
	resumeReactions := r.client.HoldReactionSends(identity)
	defer resumeReactions()

	releaseGate := r.removals.begin(identity)
	defer releaseGate()

	// Delete chat history from the local database. This is the gate
	// operation: if it fails, the peer is NOT removed and peerGen stays
	// unchanged so in-flight goroutines remain valid.
	defer r.beginSeenDeletion()()
	if _, err := r.client.DeletePeerHistory(r.opContext(), identity); err != nil {
		log.Error().Str("identity", id).Err(err).Msg("failed to delete identity chat history")
		return false, fmt.Errorf("delete identity %s: %w", id, err)
	}

	// Everything this conversation left outside the database goes with the
	// history, under the same gate — see ForgetContactState for what that
	// is and why it cannot wait until the gate comes down.
	r.client.ForgetContactState(identity)
	// The queue is empty now, so nothing of this conversation can reach the
	// wire any more and the pause has nothing left to protect.
	resumeReactions()

	// Bump generation BEFORE any best-effort cleanup. In-flight goroutines
	// (SendMessage, SendFileAnnounce) that captured gen before this point
	// will see a stale generation and discard their results. Without this
	// ordering, a slow CleanupPeer could leave a window where in-flight
	// sends slip through the peerGen guard.
	// The version move, the transfer cleanup and the drop of the in-memory
	// state are ONE section under the file barrier. Split apart, a message
	// that took its stamp before the bump would wait for the barrier and
	// then register a mapping AFTER the last cleanup ran — a transfer for a
	// contact the user deleted, outliving the deletion. Inside the section
	// the bump comes first, so whoever waited finds both a new generation
	// and, by the end, no row at all.
	fileLock := r.fileOpLock(identity)
	fileLock.Lock()

	r.mu.Lock()
	r.peerGen[identity]++
	// Removal takes the whole conversation, so both counters move: peerGen
	// alone is checked only by the paths that know to look for it.
	r.moveHistoryBackwardsLocked(identity)
	r.mu.Unlock()

	// Best-effort: clean up file transfer mappings and associated files
	// (transmit refs, downloaded files, partial downloads).
	if r.fileBridge != nil {
		r.fileBridge.CleanupPeer(identity)
	}

	r.mu.Lock()
	delete(r.peers, identity)
	r.forgetPeerMessagesLocked(identity)
	delete(r.unreadIDs, identity)
	delete(r.peerRefreshMu, identity)
	delete(r.pendingDeleteReconcile, identity)
	delete(r.pendingPreviewRepair, identity)
	r.removePeerLocked(identity)
	r.cache.Evict(identity)

	wasActive := r.activePeer == identity
	if wasActive {
		r.activePeer = domain.PeerIdentity{}
		r.peerClicked = false
		r.reader = noReader()
		r.activeMessages = nil
	}

	r.mu.Unlock()
	// The barrier comes down only now: everything a waiting registration
	// would have to see — the new generation, the cleaned transfers, the
	// missing row — is in place.
	fileLock.Unlock()

	// Best-effort: remove from the node trust store. The RPC requires a
	// live connection to the local node, which may be absent (e.g. during
	// shutdown or reconnect). Log the error but proceed — the sidebar no
	// longer depends on the trust store. Outside the file barrier (it is an
	// RPC, and no transfer waits on it) but still inside the removal
	// window, so nothing re-creates the conversation underneath it.
	if err := r.client.DeleteContact(identity); err != nil {
		log.Warn().Str("identity", id).Err(err).Msg("trust store cleanup failed (best-effort)")
	}

	// One last sweep of the history before the gate lifts. The store defers
	// writes for a conversation being removed, so nothing new should be
	// here — but a write already inside the chatlog when the gate went up
	// is not covered by that, and a row left behind is what the next
	// startup would rebuild the conversation from.
	//
	// A sweep that FAILS is reported, not logged and forgotten: the gate is
	// about to lift, and telling the user the contact is gone while its
	// history is still on disk is the one answer this function must not
	// give.
	_, sweepErr := r.client.DeletePeerHistory(r.opContext(), identity)

	// The in-memory state is gone either way, so the UI is told either way;
	// what the error changes is the ANSWER the caller gets, not the redraw.
	r.notify(UIEventSidebarUpdated)
	if wasActive {
		r.notify(UIEventMessagesUpdated)
	}

	if sweepErr != nil {
		log.Error().Str("identity", id).Err(sweepErr).Msg("dm_router: the sweep after removing the contact failed; its history may still be on disk")
		return wasActive, fmt.Errorf("delete identity %s: %w: %w", id, ErrHistorySweepFailed, sweepErr)
	}

	return wasActive, nil
}

// Start launches background goroutines and subscribes to DM-specific
// ebus events (messages, receipts). Network-layer events (peer health,
// aggregate status, contacts, identities) are handled by the
// NodeStatusMonitor — DMRouter does not subscribe to them.
// opContext is the context for repository work that no caller supplied one
// for: UI actions and ebus event handlers, which have no request of their own.
//
// It is deliberately NOT loopCtx. StopLoops cancels the loops early in the
// shutdown order — before the event bus drains — and handlers still running at
// that point publish terminal delete and recovery outcomes that must reach the
// database. opCtx is cancelled at the end of ShutdownDrain instead, once the
// bus is drained and nothing can start new work.
//
// Background is the fallback for a router built directly in a test and never
// started; a nil context panics inside database/sql.
func (r *DMRouter) opContext() context.Context {
	if r.opCtx != nil {
		return r.opCtx
	}
	return context.Background()
}

func (r *DMRouter) Start() {
	// Cancellable context for the long-lived loops below; ShutdownDrain
	// cancels it so the loops exit and release their inflight slots.
	r.loopCtx, r.loopCancel = context.WithCancel(context.Background())
	r.opCtx, r.opCancel = context.WithCancel(context.Background())

	// One checkpoint at startup, on the retrying path. storage.Open truncates
	// the log before handing the database over, but a busy reader can defeat it
	// there and it only WARNS on an ordinary open — refusing to start over a
	// checkpoint would be an outage of our own making. What the log may hold at
	// that moment is the previous run's deletions, so somebody has to keep
	// asking, and this is the component that does.
	//
	// Asked HERE and not in the constructor. The checkpointer runs on a timer
	// and reads opCtx when it fires; arming it before this line is a read of a
	// field Start is about to write. It also gave a router that was built and
	// never started — every fixture that only needs the struct — a background
	// timer that kept retrying against a database the test had already closed.
	r.deleteCheckpoint.request()

	// 1. Subscribe to DM-specific ebus events.
	r.subscribeEvents()
	if control := r.reactionControl(); control != nil {
		control.deleteRouter.Store(r)
	}

	// 2. Startup: load previews, auto-select first peer, seed the monitor.
	// Tracked: it reads and writes through the chatlog (previews,
	// mark-seen via AutoSelectPeer).
	if r.beginOp() {
		go func() {
			defer r.endOp()
			r.runStartup()
		}()
	}

	// 3. Background sweeper for the durable delete intents: whatever
	// peers still owe us a deletion, including requests scheduled by a
	// process that has since been restarted. Runs for the process
	// lifetime; see dm_router_delete.go.
	if r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.deleteRetryLoop(r.loopCtx)
		}()
	}

	// 3b. The §4.10 decrypt-recovery scheduler: durable jobs live in the
	// chatlog, so a restart resumes notice retries instead of restarting
	// lookups. Same lifetime as the delete sweepers.
	if r.recovery != nil && r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.recovery.run(r.loopCtx)
		}()
	}
	// Resolution completions feed the proof gate of both recovery legs; an
	// authoritative result also unblocks queued sender-side re-sends.
	if r.recovery != nil && r.eventBus != nil {
		r.eventBus.Subscribe(ebus.TopicIdentityResolutionChanged, func(state ebus.IdentityResolutionState) {
			r.recovery.noteResolution(state)
		})
	}

	// 3c. The queues of messages held for their recipients' layer keys: the
	// first pass reads the store for queues left by an earlier run.
	if r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.outbox.run(r.loopCtx)
		}()
	}

	// 3d. The end of a contact's mark "classic until it has keys", rung by
	// the client's recorder once the change is stored, told to the window.
	if r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.relayClassicMarkEnded(r.loopCtx)
		}()
	}

	// 3e. The layered messages still sent to a contact that downgraded by
	// a live answer, settled once the gate stored the answer or the node
	// announced the contact's push.
	r.ringDowngradeCheckOnPush()
	if r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.settleDowngradedContacts(r.loopCtx)
		}()
	}

	// 4. Wipe-tombstone reaper: prunes expired entries from the
	// in-memory tombstone set so a long-lived process does not
	// accumulate tombstones for the rest of its lifetime.
	if r.beginOp() {
		r.loopOps.Add(1)
		go func() {
			defer r.loopOps.Done()
			defer r.endOp()
			r.wipeTombstoneReaperLoop(r.loopCtx)
		}()
	}
}

// runStartup loads initial data from the database and then replays any
// message/receipt events that arrived via ebus during initialization.
// replayingStartup marks that replay, and now suppresses only the beep: the
// badge is a set, so a message counted by both the startup read and its own
// replayed event is one unread message, while suppressing the replay would
// lose the ones stored after the read was taken.
func (r *DMRouter) runStartup() {
	defer close(r.startupDone)
	defer recoverLog("initializeFromDB")
	r.initializeFromDB()

	// Deletions the user asked for in an earlier run are still owed by
	// their peers; the counts have to be on screen from the first frame,
	// not only after the next one settles.
	r.refreshPendingDeleteCounts()

	// Phase 1: replay events buffered during initializeFromDB under
	// replayingStartup=true — history, so no beeps.
	r.mu.Lock()
	r.replayingStartup = true
	buf := r.startupEventBuf
	r.startupEventBuf = nil
	dropped := r.startupDropped
	r.startupDropped = 0
	r.mu.Unlock()

	for _, ev := range buf {
		r.safeHandleEvent(ev)
	}

	if dropped > 0 {
		log.Warn().Int("dropped", dropped).Msg("startup ebus buffer overflow: some events dropped, the open conversation is re-read below")
	}

	// Phase 2: switch to live mode. Any events that arrived during Phase 1
	// replay are drained as live, which for them means the beep is no longer
	// suppressed; the badge never was.
	r.mu.Lock()
	r.replayingStartup = false
	r.startupComplete = true
	remaining := r.startupEventBuf
	r.startupEventBuf = nil
	droppedLive := r.startupDropped
	r.startupDropped = 0
	r.mu.Unlock()

	for _, ev := range remaining {
		r.safeHandleEvent(ev)
	}

	// The badge needs no reconciliation here. It is a SET of message ids: the
	// startup read and the replayed events both contribute to it, the same id
	// from both changes nothing, and a message stored between the two is
	// added by whichever of them saw it.

	if droppedLive > 0 {
		log.Warn().Int("dropped", droppedLive).Msg("startup ebus live buffer overflow: some events dropped, the open conversation is re-read below")
	}

	r.reloadAfterStartupDrops(dropped + droppedLive)

	r.notify(UIEventMessagesUpdated)
	r.notify(UIEventSidebarUpdated)
}

// reloadAfterStartupDrops re-reads the OPEN conversation from the chatlog
// when startup could not keep every event it was handed.
//
// A dropped event is not re-sent. The bus reported it DELIVERED the moment
// it entered this router's inbox, so the node counts it announced and its
// repair pass will not offer it again; the row on disk already says
// `on_wire`, and only this cache still says `queued`. Without a re-read the
// badge stays wrong until the user reopens the conversation or restarts —
// and if the recipient's receipt is also lost, nothing else ever corrects
// it. The two log lines above used to promise this reload; nothing
// performed it.
//
// Only the open conversation is re-read: it is the one whose per-message
// statuses are on screen. The sidebar's counts come from the startup read
// and from the events that DID arrive, and every other conversation is
// re-read when the user opens it.
func (r *DMRouter) reloadAfterStartupDrops(dropped int) {
	if dropped == 0 {
		return
	}
	r.mu.RLock()
	peer := r.activePeer
	r.mu.RUnlock()
	if peer.IsZero() {
		return
	}
	if r.loadConversation(peer, r.peerEpochsOf(peer)) {
		return
	}
	// A failed read is not a decision. Nothing else will re-read this
	// conversation on its own: the dropped events are gone, and clicking
	// the conversation that is already open is a no-op, so "the user will
	// reopen it" is not a recovery path. Retried off the startup
	// goroutine, which must not be held while startupDone is still
	// unclosed.
	//
	// Tracked and cancellable, like every other goroutine that touches the
	// store: an untracked one sleeping through ShutdownDrain wakes up
	// after the chatlog and the node are closed and reads them anyway.
	if !r.beginOp() {
		return
	}
	go func() {
		defer r.endOp()
		r.retryReloadAfterStartupDrops(peer)
	}()
}

// startupReloadRetries is how many times a failed re-read is offered
// again, and the waits between them. Short and bounded: the read either
// works within seconds or the conversation is stale until the user opens
// another one and comes back, which does re-read.
var startupReloadRetries = []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second}

func (r *DMRouter) retryReloadAfterStartupDrops(peer domain.PeerIdentity) {
	defer recoverLog("retryReloadAfterStartupDrops")
	ctx := r.loopCtx
	if ctx == nil {
		ctx = context.Background()
	}
	for _, wait := range startupReloadRetries {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			// Shutdown asked the loops to stop; a re-read now would run
			// against a store that is being closed.
			timer.Stop()
			return
		}
		r.mu.RLock()
		stillOpen := r.activePeer == peer
		r.mu.RUnlock()
		if !stillOpen {
			// Switching conversations re-reads the new one, and coming
			// back re-reads this one.
			return
		}
		if r.loadConversation(peer, r.peerEpochsOf(peer)) {
			r.notify(UIEventMessagesUpdated)
			return
		}
	}
	log.Warn().Str("peer", peer.String()).
		Msg("startup drop re-read failed after retries; the conversation is re-read when it is next opened")
}

// onEbusLocalChange handles TopicMessageNew and TopicReceiptUpdated events
// from ebus. Before startup completes, events are buffered (up to 256) and
// replayed by runStartup. After startup, events are processed immediately.
func (r *DMRouter) onEbusLocalChange(event protocol.LocalChangeEvent) {
	r.mu.Lock()
	if !r.startupComplete {
		const maxStartupBuf = 256
		if len(r.startupEventBuf) < maxStartupBuf {
			r.startupEventBuf = append(r.startupEventBuf, event)
		} else {
			r.startupDropped++
		}
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	r.safeHandleEvent(event)
}

func (r *DMRouter) safeHandleEvent(event protocol.LocalChangeEvent) {
	defer recoverLog("handleEvent")
	r.handleEvent(event)
}

// subscribeEvents wires up DM-specific ebus handlers. Network-layer
// events (peer health, aggregate status, contacts, identities) are
// handled by NodeStatusMonitor — DMRouter only subscribes to message
// and receipt topics.
func (r *DMRouter) subscribeEvents() {
	if r.eventBus == nil {
		return
	}

	// New direct message stored in chatlog.
	r.eventBus.Subscribe(ebus.TopicMessageNew, func(event protocol.LocalChangeEvent) {
		r.onEbusLocalChange(event)
	})

	// Delivery receipt status changed.
	r.eventBus.Subscribe(ebus.TopicReceiptUpdated, func(event protocol.LocalChangeEvent) {
		r.onEbusLocalChange(event)
	})

	// One of our own queued messages finally reached the wire. Without
	// this the badge would sit on "queued" until the recipient's receipt
	// arrives — and permanently if that receipt is lost.
	r.eventBus.Subscribe(ebus.TopicMessageEmitted, func(event protocol.LocalChangeEvent) {
		r.onEbusLocalChange(event)
	})

	// Inbound control DM (message_delete, message_delete_ack, ...).
	// Routed through onEbusLocalChange so the buffered-during-startup
	// pipeline applies uniformly. handleEvent dispatches by event.Type.
	r.eventBus.Subscribe(ebus.TopicMessageControl, func(event protocol.LocalChangeEvent) {
		r.onEbusLocalChange(event)
	})

	// A peer completing a handshake is the cheapest reliable "they are
	// back" signal there is, and it is what un-parks the deletions they
	// still owe us. Without it a request would wait out the sweep's
	// parking interval instead of going out on the next tick; the
	// interval remains the ceiling for a peer that becomes routable
	// without connecting to us directly.
	r.eventBus.Subscribe(ebus.TopicPeerConnected, func(_ domain.PeerAddress, identity domain.PeerIdentity) {
		r.reviveDeleteIntentsForPeer(identity)
	})

	r.subscribeOutboxEvents()
}

func (r *DMRouter) handleEvent(event protocol.LocalChangeEvent) {
	switch event.Type {
	case protocol.LocalChangeNewMessage:
		if event.Topic != "dm" {
			return
		}
		// Tombstone gate runs BEFORE onNewMessage so a replayed
		// envelope for a recently-wiped id is re-DELETED and its
		// UI path (decrypt + sidebar bubble + notification) is
		// short-circuited. evictWipedConversationFromUI clears
		// seenMessageIDs at wipe time, so the dedup gate alone
		// would not catch this — the explicit tombstone check is
		// load-bearing for the late-relay-replay window. Without
		// it the row reappears in the active conversation even
		// though the user has already deleted it. The guard is a
		// no-op when the id is not tombstoned, so the cost on the
		// fast path is one map lookup.
		if r.suppressIfWipeTombstoned(event) {
			return
		}
		r.onNewMessage(event)
	case protocol.LocalChangeReceiptUpdate, protocol.LocalChangeMessageEmitted:
		// Both say the same thing to this layer — the delivery status of a
		// message moved forward — and onReceiptUpdate already applies that
		// monotonically, so an emission cannot pull a bubble back from a
		// status the recipient has confirmed. What differs is who observed
		// it, and only the node cares about that.
		r.onReceiptUpdate(event)
	case protocol.LocalChangeNewControlMessage:
		r.onControlMessage(event)
	}
}

// onControlMessage is implemented in dm_router_delete.go. Keeping the
// dispatch in a sibling file isolates the message_delete /
// message_delete_ack code path so the high-traffic data-DM logic in
// this file is not contaminated by control-flow concerns.

// normalizePeer trims whitespace so that raw strings from events or headers
// never create duplicate keys in peers map or peerOrder.
func normalizePeer(p domain.PeerIdentity) domain.PeerIdentity {
	return domain.PeerIdentityFromWire(strings.TrimSpace(p.String()))
}

func (r *DMRouter) peerForMessage(event protocol.LocalChangeEvent) domain.PeerIdentity {
	if event.Sender == r.client.Address().String() {
		return normalizePeer(domain.PeerIdentityFromWire(event.Recipient))
	}
	return normalizePeer(domain.PeerIdentityFromWire(event.Sender))
}

func (r *DMRouter) isActivePeer(peer domain.PeerIdentity) bool {
	r.mu.RLock()
	active := r.activePeer
	r.mu.RUnlock()
	return active == peer
}

// PeerGeneration returns the current removal generation for a peer. It is
// bumped by RemovePeer, so a caller can capture it before a slow local
// operation (e.g. a desktop file import) and re-check afterwards: a changed
// value means the contact was deleted in the meantime and the operation must
// be abandoned rather than resurrecting the contact.
func (r *DMRouter) PeerGeneration(peer domain.PeerIdentity) uint64 {
	peer = normalizePeer(peer)
	r.mu.RLock()
	gen := r.peerGen[peer]
	r.mu.RUnlock()
	return gen
}

func (r *DMRouter) onNewMessage(event protocol.LocalChangeEvent) {
	peerID := r.peerForMessage(event)

	// Register this message so the repair-path (repairUnreadFromHeaders)
	// won't double-count it as a new unread or trigger a duplicate beep.
	//
	// The lifecycle generation is captured in the same breath, because
	// everything below it is slow: decrypting a message is an RPC, and a
	// contact removed while it runs must not be recreated by the sidebar row
	// this would otherwise write for it. A conversation new to this process
	// has generation zero on both sides and is created normally.
	apply, canAnnounce := r.lockLiveMessage(event, peerID)
	if !apply {
		return
	}
	// The sound is decided here, once, and remembered on the id itself.
	//
	// It cannot be decided by the dedup gate: a path that fails to apply a
	// message REOPENS that gate on purpose, so the message can be tried
	// again — and the retry would then announce itself a second time. Nor by
	// the badge: it is a set keyed by message id, so a repeat moves nothing
	// on it, and the conversation ON SCREEN raises no badge at all. Both of
	// those are how the same message came to make a sound with nothing to
	// show for it.
	//
	// So the fact recorded is the one being asked about: this message has
	// been announced. Everything else about it may be reopened; that may not.
	replaying := r.replayingStartup
	announce := canAnnounce && event.Sender != r.client.Address().String() && !replaying
	if event.MessageID != "" {
		// Read before writing: what is being decided is whether the sound was
		// still owed, and the write settles it either way.
		announce = announce && !r.seenMessageIDs[localMessageRef(event).Key()].announced
		r.markMessageRefHandledLocked(localMessageRef(event))
	}
	stampAtEvent := peerStamp{gen: r.peerGen[peerID], epochs: r.backwardsEpoch[peerID]}
	r.scheduleSeenSweepLocked()
	r.mu.Unlock()

	if !r.isActivePeer(peerID) {
		// Definitely not the active conversation — update sidebar only.
		if !r.updateSidebarFromEvent(event, peerID, stampAtEvent) {
			// Inline decrypt failed (missing contact keys, etc.) —
			// fall back to reading the latest preview from SQLite.
			isIncoming := event.Sender != r.client.Address().String()
			// The conversation may be new to this process, so the row is
			// created HERE — synchronously with the message that introduces
			// it, and before the goroutine is queued. Doing it inside the
			// goroutine would race a removal that completes first: the
			// goroutine would recreate the row and then find its own fresh
			// generation perfectly consistent.
			r.ensurePeerForReconcile(peerID, stampAtEvent.gen)
			if !r.beginOp() {
				return
			}
			go func() {
				defer r.endOp()
				defer recoverLog("onNewMessage.nonActive.decryptFail")
				switch r.reconcilePeerFromStore(r.opContext(), peerID, false, true) {
				case reconcileApplied:
					// The sidebar now matches the chatlog; fall through to
					// the badge, which this path owns.
				case reconcilePeerGone:
					// The user removed the contact while this was queued.
					// Marking it unread would put the conversation back.
					return
				default:
					// Nothing was reconciled — a failed read, a contended
					// peer, or no history at all. Reopen the dedup gate so
					// the repair path can rediscover the message.
					r.evictSeenRefs(localMessageRef(event))
					return
				}
				r.mu.Lock()
				if _, alive := r.peers[peerID]; !alive {
					r.mu.Unlock()
					return
				}
				// The badge is event-driven on this path: the
				// reconciliation above deliberately leaves Unread
				// alone, so this is the only record the message gets.
				// Startup replay is NOT suppressed — the id is a set
				// member, so the snapshot reporting it too costs
				// nothing, while skipping it loses every message
				// stored after the snapshot was taken.
				//
				// Re-check: if the user opened this chat while the
				// goroutine was running, SelectPeer already cleared
				// unread. Marking now would re-add the badge on an
				// already-visible conversation.
				if isIncoming && r.activePeer != peerID {
					r.markUnreadLocked(peerID, domain.MessageID(event.MessageID))
				}
				r.promotePeerLocked(peerID)
				r.mu.Unlock()
				r.notify(UIEventSidebarUpdated)
			}()
		} else {
			r.notify(UIEventSidebarUpdated)
		}
		// Sound notification for incoming messages (sender is not us).
		if announce {
			r.notify(UIEventBeep)
		}
		return
	}

	// Active peer, but cache may still be loading (peer just switched).
	if !r.cache.MatchesPeer(peerID) {
		// Cache not ready yet — trigger a full reload which will pick up
		// the new message. Try to decrypt inline so (a) the sidebar preview
		// updates immediately and (b) we have the DirectMessage as a fallback
		// if the full reload fails.
		var decryptedMsg *DirectMessage
		msg := r.client.DecryptIncomingMessage(r.opContext(), event)
		if msg != nil {
			decryptedMsg = msg
			r.mu.Lock()
			// The decrypt is an RPC; the contact may be gone by now, and
			// setPeerPreviewLocked would create its row again.
			outcome := r.applyIncomingMessageLocked(peerID, *msg, stampAtEvent)
			r.mu.Unlock()
			switch outcome {
			// applyPreviewUnplaceable needs no repair of its own here: this
			// branch always follows with reloadAndRefreshPreview, which reads
			// the conversation from the store anyway — and queues a repair
			// itself if that read is the one that fails.
			case applyApplied, applyPreviewUnplaceable:
				// The file mapping goes through the same guard, and only
				// after it: registering first would put a transfer back for
				// a contact whose transfers were just cleaned up.
				r.registerFileReceiveForLivePeer(msg, peerID, stampAtEvent)
				r.notify(UIEventSidebarUpdated)
			case applyStale:
				// Something in this conversation was deleted meanwhile; the
				// database knows what survived, this goroutine does not.
				if !r.recoverFromStaleApply(peerID, msg) {
					r.evictSeenRefs(localMessageRef(event))
				}
			case applyPeerGone:
			}
		}
		if announce {
			r.notify(UIEventBeep)
		}
		// Before the goroutine, not inside it: a removal that completes
		// first must not be undone by a row the queued work creates for
		// itself.
		r.ensurePeerForReconcile(peerID, stampAtEvent.gen)
		if !r.beginOp() {
			return
		}
		go func() {
			defer r.endOp()
			defer recoverLog("onNewMessage.midSwitch")
			if !r.reloadAndRefreshPreview(peerID, event.MessageID, localMessageRef(event)) {
				// Full reload failed. If we decrypted the message inline
				// and the user is still on this peer, seed the cache so
				// the user sees the message instead of a blank screen.
				// The activePeer check MUST guard cache.Load — without it
				// a peer switch during the goroutine would overwrite the
				// ConversationCache for the new selection, corrupting
				// MatchesPeer/HasMessage for subsequent paths.
				// The seed reads the message it shows; the load that
				// later carries out the open reads the rest.
				if decryptedMsg != nil && r.seedOpeningConversation(peerID, stampAtEvent, *decryptedMsg) {
					r.notify(UIEventMessagesUpdated)
					r.notify(UIEventSidebarUpdated)
				}
				return
			}
			// Read by the load itself: as the open, if it carried it out,
			// and otherwise as an arrival meeting the reader.
			r.notify(UIEventMessagesUpdated)
			r.notify(UIEventSidebarUpdated)
		}()
		return
	}

	// Already in the cache means a reload brought it in, and that reload met
	// the reader with it (loadConversation). It did not announce the first
	// live event: keep that event's sound even when there is no row to append.
	if r.cache.HasMessageRef(localMessageRef(event)) {
		if announce {
			r.notify(UIEventBeep)
		}
		return
	}

	msg := r.client.DecryptIncomingMessage(r.opContext(), event)
	if msg == nil {
		if announce {
			r.notify(UIEventBeep)
		}
		r.ensurePeerForReconcile(peerID, stampAtEvent.gen)
		if !r.beginOp() {
			return
		}
		go func() {
			defer r.endOp()
			defer recoverLog("onNewMessage.decryptFail")
			// The reload is what puts the message in front of the reader,
			// and it asks the reader about it (loadConversation).
			if !r.reloadAndRefreshPreview(peerID, event.MessageID, localMessageRef(event)) {
				return
			}
			r.notify(UIEventMessagesUpdated)
			r.notify(UIEventSidebarUpdated)
		}()
		return
	}

	// The §4.10 receiver-side qualifying work (established fact, retry_of
	// acceptance) fired inside DecryptIncomingMessage via the
	// onDecryptSuccess chokepoint — every decrypt path shares it, so no
	// per-branch handling here.

	if !r.deliverDecryptedMessage(msg, peerID, stampAtEvent) {
		// The conversation moved off screen while the message was being
		// decrypted; it has been handled as a background arrival, badge
		// included.
		r.notify(UIEventSidebarUpdated)
		if announce {
			r.notify(UIEventBeep)
		}
		return
	}

	r.notify(UIEventMessagesUpdated)
	r.notify(UIEventSidebarUpdated)

	// Sound notification for every incoming message, regardless of which
	// chat is currently active. Suppressed during startup replay, and for a
	// message this process has already announced.
	if announce {
		r.notify(UIEventBeep)
	}
	// Whether the reader saw it — and so whether it got its receipt or a
	// badge — was settled by deliverDecryptedMessage.
}

func (r *DMRouter) onReceiptUpdate(event protocol.LocalChangeEvent) {
	receiptPeer := r.peerForMessage(event)

	if !r.isActivePeer(receiptPeer) {
		// Not the active peer — ignore; repair-path picks it up later.
		return
	}

	if !r.cache.MatchesPeer(receiptPeer) {
		// Active peer but cache still loading — trigger reload to pick up
		// the receipt update.
		if !r.beginOp() {
			return
		}
		go func() {
			defer r.endOp()
			r.loadConversation(receiptPeer, r.peerEpochsOf(receiptPeer))
			r.notify(UIEventMessagesUpdated)
		}()
		return
	}

	deliveredAt := domain.TimeFromNonZero(event.DeliveredAt)

	ref := statusEventRef(event)
	if r.cache.UpdateStatusRef(ref, event.Status, deliveredAt, true) {
		r.mu.Lock()
		r.refreshActiveMessagesLocked()
		r.mu.Unlock()
		r.notify(UIEventMessagesUpdated)
	} else if !r.cache.HasMessageRef(ref) || r.cache.ShowsUndeliverableRef(ref) {
		// A receipt never moves a bubble out of undeliverable, but the store
		// does for one settled no_signed_receipt that a late signed receipt
		// confirmed; which reason it was only the store knows, so the
		// conversation is read again from it.
		if !r.beginOp() {
			return
		}
		go func() {
			defer r.endOp()
			r.loadConversation(receiptPeer, r.peerEpochsOf(receiptPeer))
			r.notify(UIEventMessagesUpdated)
		}()
	}
}

func (r *DMRouter) initializeFromDB() {
	r.resetIdentityState()

	// Always run an initial health probe at the end so contacts appear
	// in sidebar immediately, even when previews are empty.
	defer r.pollHealth()

	var previews []ConversationPreview
	// Captured before the fetch for the same reason every other chatlog read
	// captures it: the retry loop can spend seconds here, and the answer must
	// not create a row for a contact removed in the meantime. The sidebar is
	// normally empty at this point, which is why this was the last read
	// without a guard — and "normally" is not an invariant.
	var previewsBefore map[domain.PeerIdentity]peerEpochs
	const maxRetries = 3
	for attempt := 1; attempt <= maxRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var err error
		previewsBefore = r.backwardsEpochSnapshot()
		previews, err = r.client.FetchConversationPreviews(ctx)
		cancel()
		if err == nil && len(previews) > 0 {
			break
		}
		if attempt < maxRetries {
			log.Warn().Err(err).Int("attempt", attempt).Msg("seedPreviews fetch failed, retrying")
			time.Sleep(time.Duration(attempt) * time.Second)
		} else {
			log.Warn().Err(err).Msg("seedPreviews fetch failed after all retries")
		}
	}
	if len(previews) != 0 {
		r.seedPreviews(previews, previewsBefore)
	}

	// Both history reads happen off the startup path. Startup holds the ebus
	// buffer open until it finishes, and that buffer DROPS its overflow at
	// 256 events, so a slow database must not be allowed to lengthen it.
	// Both merge idempotently, so they can land whenever they land.
	//
	// Started even when the preview fetch came back empty: the badge scan is
	// the only thing that reads delivery_status for a conversation with no
	// live header traffic, so skipping it would leave a quiet conversation's
	// unread messages badgeless for the session. (The header path no longer
	// depends on it — it reads the stored statuses itself — but it only ever
	// sees the messages the node still holds in memory.)
	if r.beginOp() {
		go func() {
			defer r.endOp()
			defer recoverLog("seedHistoryEvidence")
			r.seedHistoryEvidence(r.opContext())
		}()
	}

	if len(previews) == 0 {
		return
	}

	me := r.client.Address()
	var firstPeer domain.PeerIdentity
	r.mu.RLock()
	if len(r.peerOrder) > 0 {
		firstPeer = r.peerOrder[0]
	}
	r.mu.RUnlock()

	if firstPeer.IsZero() {
		for _, p := range previews {
			if p.PeerAddress != me && !p.PeerAddress.IsZero() {
				firstPeer = p.PeerAddress
				break
			}
		}
	}
	if firstPeer.IsZero() {
		return
	}

	r.mu.Lock()
	var selectedPeer domain.PeerIdentity
	switch {
	case strings.TrimSpace(r.activePeer.String()) != "":
		selectedPeer = r.activePeer
	case r.noStartupAutoSelect:
		// Nothing was open and this build must not open anything (phone
		// layout): leave the selection empty so the UI shows the contact
		// list, and do not mark any conversation seen.
		r.mu.Unlock()
		return
	default:
		selectedPeer = firstPeer
		r.pendingRecipientText = firstPeer
	}
	// Clear activePeer so AutoSelectPeer always sees a peer switch
	// and triggers a full load. Without this, a reconnect (activePeer
	// already set) would skip loadConversation because selectPeerCore
	// treats same-peer + programmatic selection as a no-op.
	r.activePeer = domain.PeerIdentity{}
	r.mu.Unlock()

	// Delegate to AutoSelectPeer which handles the full lifecycle:
	// set activePeer, peerClicked=true, optimistic unread clear,
	// loadConversation, doMarkSeen, and rollback on failure.
	r.AutoSelectPeer(selectedPeer)
	// pollHealth() is called via defer at function start.
}

func (r *DMRouter) resetIdentityState() {
	r.mu.Lock()
	// Every chatlog read still in flight belongs to the previous identity.
	// Bumped BEFORE the sidebar is wiped, and for every peer that had one —
	// including the ones that never moved backwards and so have no entry
	// yet, whose epoch would otherwise still read zero and let a stale
	// answer look current. The map itself is deliberately never cleared: an
	// epoch that starts over is an epoch that proves nothing.
	for peer, epochs := range r.backwardsEpoch {
		epochs.unread++
		epochs.history++
		r.backwardsEpoch[peer] = epochs
	}
	for peer := range r.peers {
		if _, tracked := r.backwardsEpoch[peer]; !tracked {
			r.moveHistoryBackwardsLocked(peer)
		}
	}
	r.peers = make(map[domain.PeerIdentity]*RouterPeerState)
	r.unreadIDs = nil
	r.peerRefreshMu = nil
	r.pendingDeleteReconcile = nil
	r.pendingPreviewRepair = nil
	r.peerOrder = nil
	r.activePeer = domain.PeerIdentity{}
	r.peerClicked = false
	r.reader = noReader()
	r.activeMessages = nil
	r.seenMessageIDs = make(map[string]messageGate)
	r.seenSinceSweep = 0
	r.seenRevision++
	r.seenInvalidations.Add(1)
	r.initialSynced = false
	r.setSendStatusLocked("")
	r.pendingScrollToEnd = false
	r.pendingComposerRestore = nil
	r.pendingRecipientText = domain.PeerIdentity{}
	r.mu.Unlock()

	// Clear the monitor so the next FetchAndSeed seeds fresh data from
	// ProbeNode instead of preserving stale state from a previous session.
	if r.statusMonitor != nil {
		r.statusMonitor.Reset()
	}

	r.cache.Load(domain.PeerIdentity{}, nil, 0)
}

// pollHealth seeds the NodeStatusMonitor from a ProbeNode RPC and
// performs DM-specific repairs (unread badges, delivery receipts).
// Called once during startup (initializeFromDB).
//
// Network-layer fields (PeerHealth, AggregateStatus, Contacts, etc.)
// are delegated to NodeStatusMonitor.FetchAndSeed which handles
// ebus-aware merging. DMRouter only processes DM-specific data
// (DMHeaders, DeliveryReceipts) from the probe result.
func (r *DMRouter) pollHealth() {
	ctx := context.Background()

	var status NodeStatus
	if m, ok := r.statusMonitor.(*NodeStatusMonitor); ok {
		status = m.FetchAndSeed(ctx)
	} else {
		// Test doubles / mock providers — fall back to direct probe.
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		status = r.client.ProbeNode(probeCtx)
		cancel()
	}

	r.repairUnreadFromHeaders(status)

	r.mu.RLock()
	activePeer := r.activePeer
	r.mu.RUnlock()

	if !activePeer.IsZero() {
		r.applyReceiptRepair(activePeer, status.DeliveryReceipts)
	}

	r.notify(UIEventStatusUpdated)
}

// epochBefore is the peer's backwards-move counters as they were BEFORE the
// caller began the work this load belongs to. It is a parameter rather than
// something read here because the caller's own slow steps count: by the time
// this function starts, a deletion may already have happened, and reading the
// counters now would compare the answer against a state that already includes
// it.
func (r *DMRouter) loadConversation(peerAddress domain.PeerIdentity, epochBefore peerEpochs) bool {
	// The generation as it is now, the counters as the caller captured them
	// before its own slow steps.
	stamp := r.peerStampOf(peerAddress)
	stamp.epochs = epochBefore

	// The boundary the read is authoritative about, taken BEFORE it: rows
	// at or below this one the read was in a position to return, so their
	// absence means deletion. Anything above appeared while it ran.
	authoritativeUpTo := r.cache.HighestSeq()
	if r.cache.PeerAddress() != peerAddress {
		authoritativeUpTo = 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	messages, err := r.client.FetchConversation(ctx, peerAddress)
	cancel()

	if err != nil {
		log.Warn().Err(err).Str("peer", peerAddress.String()).Msg("conversation load failed")
		return false
	}

	// One check, in one place, BEFORE anything is applied — the load and
	// the side effects both hang off it. Checking early and applying later
	// is what let a deletion land in between: the snapshot was discarded
	// but the transfers it named had already been registered again.
	r.mu.Lock()
	if r.activePeer != peerAddress || r.backwardsEpoch[peerAddress].history != epochBefore.history {
		// Either the user moved on, or a row left this conversation while
		// the three-second read ran — the eviction that removed it from the
		// cache has already happened, and this answer predates it. The
		// caller treats false as "try again".
		r.mu.Unlock()
		return false
	}
	held := r.heldMessageIDsLocked(peerAddress)
	r.cache.Load(peerAddress, messages, authoritativeUpTo)
	r.reader.contentPending = false
	r.refreshActiveMessagesLocked()
	// The load an open is waiting for shows the end, places the divider and
	// reads the whole conversation — whoever ran it: when the selection's own
	// load failed, the next reload is the one that puts the conversation on
	// screen, and nothing else will read it. Any other reload of the
	// conversation on screen leaves the reader where they are, and what it
	// brought in that was not there before meets the reader here — it is the
	// reload that put it in front of them, whichever message the reload was
	// run for. Which one this is was decided by the selection, not by whether
	// the cache already held the peer: leaving a conversation keeps its cache
	// warm, and coming back to it is an open all the same.
	openRead, opened := r.showOpenedConversationLocked()
	var seen []DirectMessage
	if !opened {
		seen = r.admitReloadedArrivalsLocked(peerAddress, held)
	}
	r.mu.Unlock()

	// Register receiver-side mappings for the file announcements in what was
	// just loaded — transfer state has to survive a restart. After the
	// check, never before it: a contact removed while the fetch ran has had
	// its transfers cleaned up, and re-registering them here would put back
	// exactly what the removal took away.
	myAddr := r.client.Address()
	for i := range messages {
		if messages[i].Command == domain.DMCommandFileAnnounce && messages[i].Sender != myAddr {
			r.registerFileReceiveForLivePeer(&messages[i], peerAddress, stamp)
		}
	}

	if opened {
		r.readOpenedConversationInBackground(peerAddress, openRead)
	} else {
		r.sendSeenReceipts(peerAddress, seen)
	}
	return true
}

// alreadyReadHeaderIDs answers, for the incoming headers of a first sync,
// which messages the DATABASE calls read.
//
// The header carries no delivery status, and the node's in-memory topic
// outlives a desktop session: attach a UI to a running node and the first
// poll offers back every message of the previous session. Those are the ones
// this suppresses. Everything else — unread in the database, or not in the
// database at all — is the header's to badge, so this path needs no other
// read to finish first. That independence is the point: an earlier version
// deferred to the startup badge seed, and a seed that never ran (or never
// succeeded) left every stored message badgeless for the session.
//
// A failed read suppresses nothing, so every header decides for itself: a
// badge too many is cleared by opening the conversation, a badge lost is not.
func (r *DMRouter) alreadyReadHeaderIDs(ctx context.Context, headers []DMHeader, me domain.PeerIdentity, seen []bool) map[domain.MessageRef]struct{} {
	reader := r.chatHistory()
	if reader == nil {
		return nil
	}

	candidates := make([]domain.MessageRef, 0, len(headers))
	for i, header := range headers {
		if seen[i] {
			continue
		}
		if header.Recipient != me || header.Sender == me {
			continue
		}
		candidates = append(candidates, headerMessageRef(header))
	}
	if len(candidates) == 0 {
		return nil
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	statuses, err := reader.StoredMessageRefStatuses(readCtx, candidates)
	if err != nil {
		log.Warn().Err(err).Int("headers", len(candidates)).Msg("first sync: read state unknown, headers badge on their own")
		return nil
	}

	read := make(map[domain.MessageRef]struct{}, len(statuses))
	for id, status := range statuses {
		if status == chatlog.StatusSeen {
			read[id] = struct{}{}
		}
	}
	return read
}

// doMarkSeen sends "seen" receipts for the active conversation.
// Verifies that activePeer still matches peerAddress before copying activeMessages.
// Without this check, a fast peer switch could cause doMarkSeen to grab messages
// from the new peer, send an empty/irrelevant MarkConversationSeen (which succeeds
// vacuously), and then falsely clear unread for the old peer — a permanent badge loss.
func (r *DMRouter) doMarkSeen(peerAddress domain.PeerIdentity) bool {
	r.mu.RLock()
	if r.activePeer != peerAddress || r.readerBackground {
		r.mu.RUnlock()
		// Peer switched since we started — activeMessages belong to a
		// different conversation.  Return false so the caller restores
		// the optimistic unread clear.
		return false
	}
	var msgs []DirectMessage
	if len(r.activeMessages) > 0 {
		msgs = append([]DirectMessage(nil), r.activeMessages...)
	}
	r.mu.RUnlock()

	return r.markBatchSeen(peerAddress, msgs)
}

// markBatchSeen sends the seen receipts for a whole-conversation read and, when
// they went through, takes what they carried off the badge. False when there
// is nothing to send — no messages loaded — or the RPC failed; the caller
// decides what goes back.
func (r *DMRouter) markBatchSeen(peerAddress domain.PeerIdentity, msgs []DirectMessage) bool {
	if len(msgs) == 0 {
		// No messages loaded — conversation may not have loaded yet.
		return false
	}

	seenCtx, seenCancel := context.WithTimeout(r.opContext(), seenReceiptTimeout)
	err := r.markConversationSeen(seenCtx, peerAddress, msgs)
	seenCancel()

	if err != nil {
		log.Warn().Err(err).Str("peer", peerAddress.String()).
			Int("messages", len(msgs)).Str("first_message_id", msgs[0].ID).
			Msg("MarkConversationSeen failed")
		return false
	}

	// Only the ids that were actually sent are cleared. The RPC took time,
	// and a message that arrived while it ran was never in the batch — its
	// receipt was never sent, so it is still unread.
	seen := make([]domain.MessageID, 0, len(msgs))
	for i := range msgs {
		seen = append(seen, domain.MessageID(msgs[i].ID))
	}
	r.mu.Lock()
	r.dropUnreadLocked(peerAddress, seen...)
	r.mu.Unlock()

	r.notify(UIEventSidebarUpdated)
	return true
}

func (r *DMRouter) applyReceiptRepair(activePeer domain.PeerIdentity, receipts []DeliveryReceipt) {
	if activePeer.IsZero() || !r.cache.MatchesPeer(activePeer) {
		return
	}

	myAddr := r.client.Address()
	updated := false
	for _, rc := range receipts {
		var peer domain.PeerIdentity
		if rc.Sender == myAddr {
			peer = rc.Recipient
		} else if rc.Recipient == myAddr {
			peer = rc.Sender
		} else {
			continue
		}
		if peer != activePeer {
			continue
		}

		if r.cache.UpdateStatusRef(domain.MessageRef{Topic: "dm", ID: rc.MessageID, Sender: rc.Recipient.String(), Recipient: rc.Sender.String()}, rc.Status, domain.TimeFromNonZero(rc.DeliveredAt), true) {
			updated = true
		}
	}

	if updated {
		r.mu.Lock()
		r.refreshActiveMessagesLocked()
		r.mu.Unlock()
		r.notify(UIEventMessagesUpdated)
	}
}

// historyReadAttempts bounds the startup retries. These reads are the only
// ones of their kind on the startup path — nothing else re-reads
// delivery_status, and nothing else gives an existing conversation its
// last-online line — so a contact who never writes again would otherwise go
// the whole session without either. Three attempts cover a database still
// settling after launch.
const historyReadAttempts = 3

// historyReadRetryDelay is the linear step between those attempts.
const historyReadRetryDelay = time.Second

// historyReadTimeout bounds one attempt.
const historyReadTimeout = 5 * time.Second

// seedHistoryEvidence runs both history reads and publishes the result.
//
// Publishing is the part that is easy to forget: Snapshot() serves a cache
// that only notify() rebuilds, so what these two write stays invisible until
// some unrelated event notifies. On the retry path there is no unrelated
// event to wait for — startup's own notify fired long ago, and a contact who
// is about to write again is not the one this retried for.
func (r *DMRouter) seedHistoryEvidence(ctx context.Context) {
	changed := r.seedUnreadIDs(ctx)
	if r.seedLastIncoming(ctx) {
		changed = true
	}
	if changed {
		r.notify(UIEventSidebarUpdated)
	}
}

// backwardsEpochSnapshot captures every peer's counters in one pass, for a
// read that answers about many conversations at once. Taken immediately
// before the query it belongs to — one snapshot shared by two reads would
// make the second one refuse everything the first one's wait allowed to
// change.
func (r *DMRouter) backwardsEpochSnapshot() map[domain.PeerIdentity]peerEpochs {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[domain.PeerIdentity]peerEpochs, len(r.peers)+len(r.backwardsEpoch))
	for peer := range r.peers {
		out[peer] = r.backwardsEpoch[peer]
	}
	// Also the peers with no row: a removed conversation keeps its counters
	// precisely so a read that predates the removal cannot bring it back, and
	// snapshotting zero for it would hand that read a matching baseline.
	for peer, epochs := range r.backwardsEpoch {
		out[peer] = epochs
	}
	return out
}

// readHistoryWithRetry runs one history read until it answers, giving up
// after historyReadAttempts. name identifies the read in the logs and in the
// warning that ends the last attempt.
func readHistoryWithRetry[T any](ctx context.Context, name string, read func(context.Context) (T, error)) (T, bool) {
	var zero T
	for attempt := 1; attempt <= historyReadAttempts; attempt++ {
		readCtx, cancel := context.WithTimeout(ctx, historyReadTimeout)
		result, err := read(readCtx)
		cancel()
		if err == nil {
			return result, true
		}
		if attempt == historyReadAttempts {
			log.Warn().Err(err).Int("attempts", attempt).Str("read", name).Msg("dm_router: chat history unavailable at startup")
			return zero, false
		}
		log.Warn().Err(err).Int("attempt", attempt).Str("read", name).Msg("dm_router: chat history read failed, retrying")

		select {
		case <-ctx.Done():
			return zero, false
		case <-time.After(time.Duration(attempt) * historyReadRetryDelay):
		}
	}
	return zero, false
}

// seedLastIncoming recomputes, for every sidebar peer, the newest message
// that peer wrote, and holds it in memory.
//
// It is deliberately recomputed rather than persisted. The value is derived
// from the chatlog — messages arrive, messages get deleted — so a durable
// copy would be a second thing to keep in step with the first, needing a
// version to order its writers that a sidebar label does not justify.
// Reading it back costs one scan of a covering index at startup, in a
// background goroutine.
//
// The scan MERGES rather than assigns: it runs while events are already
// being handled, and the value it carries can only be older than what an
// event wrote, so taking the maximum is both correct and order-independent.
// The bool reports whether any peer changed, so the caller can publish a
// snapshot: nothing else re-reads this, and the UI shows only what notify
// composed.
func (r *DMRouter) seedLastIncoming(ctx context.Context) bool {
	reader := r.chatHistory()
	if reader == nil {
		return false
	}
	// Captured inside the closure so it belongs to the attempt that answers,
	// not to the first one: the retries span up to eighteen seconds, and a
	// snapshot older than the read would refuse peers that moved during a
	// wait this read already survived.
	var before map[domain.PeerIdentity]peerEpochs
	result, ok := readHistoryWithRetry(ctx, "last_incoming", func(ctx context.Context) (map[domain.PeerIdentity]time.Time, error) {
		before = r.backwardsEpochSnapshot()
		return reader.LastIncomingAtPerPeer(ctx, r.now())
	})
	if !ok {
		// The sidebar keeps whatever presence data the node has. A contact
		// who writes again repairs their own row; one who does not is the
		// reason this retried at all.
		return false
	}
	return r.applyScannedLastIncoming(result, before)
}

// chatHistory returns the chatlog surface these reads go through: the
// injected one when a test supplied it, otherwise the store itself. nil means
// there is no history to read — a client without persistence.
func (r *DMRouter) chatHistory() chatHistoryReader {
	if r.history != nil {
		return r.history
	}
	if r.client == nil || r.client.chatlog == nil {
		return nil
	}
	store := r.client.chatlog.Store()
	if store == nil {
		return nil
	}
	return store
}

// seedUnreadIDs loads the unseen incoming ids from the chatlog into the
// per-peer sets. It is a union, not an assignment: events replayed from the
// startup buffer may already have added some of these ids, and adding them
// again is what makes the two sources safe to combine in any order.
//
// It retries like the scan beside it rather than settling for one attempt:
// for a conversation with no live header traffic it is the only thing that
// reads delivery_status at all.
//
// The bool reports whether any badge changed, so the caller can publish a
// snapshot.
func (r *DMRouter) seedUnreadIDs(ctx context.Context) bool {
	reader := r.chatHistory()
	if reader == nil {
		return false
	}
	var before map[domain.PeerIdentity]peerEpochs
	unseen, ok := readHistoryWithRetry(ctx, "unseen_incoming", func(ctx context.Context) (map[domain.PeerIdentity][]domain.MessageID, error) {
		before = r.backwardsEpochSnapshot()
		return reader.UnseenIncomingIDs(ctx)
	})
	if !ok {
		log.Warn().Msg("seedUnreadIDs: unread badges start from the events alone")
		return false
	}

	me := r.client.Address()
	changed := false
	r.mu.Lock()
	defer r.mu.Unlock()
	for peer, ids := range unseen {
		if peer.IsZero() || peer == me {
			continue
		}
		if r.backwardsEpoch[peer].unread != before[peer].unread {
			// Read before something lowered this peer's badge — a mark-seen
			// for the conversation the user opened, a deletion — and applied
			// after. Adding these ids now would badge messages that have
			// since been read or removed. This covers the open conversation
			// too, whose mark-seen bumps the same counter, without needing a
			// rule about the active peer: the badge for a chat that failed
			// to open is rebuilt from the database by repairBadgeFromStore.
			continue
		}
		if _, alive := r.peers[peer]; !alive {
			// The scan reads the database, which still holds the messages of
			// a conversation the user removed while it ran. Creating the row
			// would put that conversation back on the sidebar, badge first —
			// the seed is a reconciliation like any other, and a
			// reconciliation never creates a peer.
			continue
		}
		before := len(r.unreadIDs[peer])
		for _, id := range ids {
			r.markUnreadLocked(peer, id)
		}
		if len(r.unreadIDs[peer]) != before {
			changed = true
		}
	}
	return changed
}

// applyScannedLastIncoming merges the scan's answer into every peer it found
// something for. A merge, not an assignment: the scan runs while events are
// already being handled, and the value it carries can only be older than what
// an event wrote — never newer — so taking the maximum is both correct and
// order-independent. Peers the scan found nothing for are left alone, because
// "the query returned no row" and "this peer has no incoming message" are
// only the same statement if nothing arrived meanwhile.
// The bool reports whether any peer changed, so the caller can publish a
// snapshot.
func (r *DMRouter) applyScannedLastIncoming(lastIncoming map[domain.PeerIdentity]time.Time, before map[domain.PeerIdentity]peerEpochs) bool {
	me := r.client.Address()

	changed := false
	r.mu.Lock()
	defer r.mu.Unlock()
	for peer, at := range lastIncoming {
		if peer.IsZero() || peer == me {
			continue
		}
		state, alive := r.peers[peer]
		if !alive {
			continue
		}
		if r.backwardsEpoch[peer].history != before[peer].history {
			// A deletion landed while the scan ran, and the row it read may
			// be the one that was deleted. The delete path has already
			// recomputed this peer from the database; taking a maximum
			// against a pre-deletion answer would undo exactly that.
			//
			// The HISTORY counter only: marking a conversation read removes
			// no rows, and gating this on the badge's movers would make the
			// conversation that opens at launch refuse its own scan.
			continue
		}
		before := state.LastIncomingAt
		r.noteIncomingAtLocked(peer, at)
		if r.peers[peer].LastIncomingAt != before {
			changed = true
		}
	}
	return changed
}

func (r *DMRouter) seedPreviews(previews []ConversationPreview, before map[domain.PeerIdentity]peerEpochs) {
	me := r.client.Address()

	// Sort: unread first, higher unread counts ahead within that group.
	// Everything else keeps the order it arrived in — the store hands these
	// back newest-arrival first, and a STABLE sort is what preserves it.
	// Ranking the rest by timestamp instead put the launch order in the hands
	// of the senders' clocks, the same mistake the preview merge used to make.
	// The UI layer applies its own 4-tier sort (online/offline × unread/read)
	// on top, using this as its stable input.
	sort.SliceStable(previews, func(i, j int) bool {
		ui, uj := previews[i].UnreadCount, previews[j].UnreadCount
		if (ui > 0) != (uj > 0) {
			return ui > 0 // unread before read
		}
		if ui > 0 && uj > 0 && ui != uj {
			return ui > uj // within unread group: higher count first
		}
		return false
	})

	r.mu.Lock()
	// Track peers whose event-path data is fresher than the SQL snapshot.
	// These peers keep their current peerOrder position instead of being
	// repositioned by the stale startup sort.
	fresherPeers := make(map[domain.PeerIdentity]struct{})
	for _, p := range previews {
		if p.PeerAddress == me || p.PeerAddress.IsZero() {
			continue
		}
		if r.backwardsEpoch[p.PeerAddress].history != before[p.PeerAddress].history {
			// The conversation moved — a message deleted, the thread wiped,
			// the contact removed (all three bump the history counter) —
			// while the fetch ran. Creating its row would put it back with
			// the message the user removed inside it.
			fresherPeers[p.PeerAddress] = struct{}{}
			continue
		}
		if !r.tryEnsurePeerLocked(p.PeerAddress) {
			// Being removed right now: the seed must not put it back.
			fresherPeers[p.PeerAddress] = struct{}{}
			continue
		}
		// The event path runs in parallel with initializeFromDB, and what it
		// has already written can be either NEWER than this read (a message
		// stored while the query ran) or OLDER (the startup replay, which
		// re-delivers messages the database has held for days). The seed
		// therefore cannot assume it is behind, and the shared rule sorts the
		// two out by arrival sequence. A peer it stands aside for keeps its
		// position in peerOrder as well as its preview, since the startup
		// order is about the same stale answer.
		if !r.applyPreviewLocked(p.PeerAddress, p).written() {
			fresherPeers[p.PeerAddress] = struct{}{}
			continue
		}
	}

	// Rebuild peerOrder: peers whose SQL data was applied are repositioned
	// according to the startup sort; fresher/event-only peers keep their
	// current relative position in peerOrder.
	//
	// Strategy: walk current peerOrder and collect slot indices that belong
	// to "SQL-applied" peers (not fresher, present in previews). Then fill
	// those slots with the SQL-sorted order while leaving other slots
	// untouched. Finally, append any SQL-applied peers that were newly
	// created by ensurePeerLocked (not yet in peerOrder).
	sqlApplied := make(map[domain.PeerIdentity]struct{}, len(previews))
	sqlSorted := make([]domain.PeerIdentity, 0, len(previews))
	seen := make(map[domain.PeerIdentity]struct{}, len(previews))
	for _, p := range previews {
		if p.PeerAddress == me || p.PeerAddress.IsZero() {
			continue
		}
		if _, dup := seen[p.PeerAddress]; dup {
			continue
		}
		seen[p.PeerAddress] = struct{}{}
		if _, fresher := fresherPeers[p.PeerAddress]; fresher {
			continue
		}
		sqlApplied[p.PeerAddress] = struct{}{}
		sqlSorted = append(sqlSorted, p.PeerAddress)
	}

	newOrder := make([]domain.PeerIdentity, 0, len(r.peerOrder))
	sqlIdx := 0
	for _, peer := range r.peerOrder {
		if _, ok := sqlApplied[peer]; ok {
			// This slot held a SQL-applied peer; replace with next
			// peer from the sorted SQL order.
			if sqlIdx < len(sqlSorted) {
				newOrder = append(newOrder, sqlSorted[sqlIdx])
				sqlIdx++
			}
		} else {
			// Fresher or event-only peer — keep in place.
			newOrder = append(newOrder, peer)
		}
	}
	// Append any remaining SQL-sorted peers that were newly created by
	// ensurePeerLocked and didn't occupy a slot in the old peerOrder.
	for ; sqlIdx < len(sqlSorted); sqlIdx++ {
		newOrder = append(newOrder, sqlSorted[sqlIdx])
	}
	r.peerOrder = newOrder

	r.mu.Unlock()
}

// updateSidebarFromEvent tries to decrypt the incoming event inline and update
// peers[].Preview + Unread. Returns true when the preview was updated
// successfully, false when decryption failed and the caller must fall back to
// updatePreviewFromStore.
//
// The decrypt step is isolated from the apply step (see
// applyDecryptedMessageToSidebar) so tests can drive the apply
// branch with synthetic DirectMessages — notably, the regression
// test that verifies inbound file_announce messages registered for
// non-active conversations actually appear in
// FileTransferManager.AllTransfersSnapshot.
func (r *DMRouter) updateSidebarFromEvent(event protocol.LocalChangeEvent, peerID domain.PeerIdentity, stamp peerStamp) bool {
	msg := r.client.DecryptIncomingMessage(r.opContext(), event)
	if msg == nil {
		return false
	}
	r.applyDecryptedMessageToSidebar(msg, peerID, stamp)
	return true
}

// applyDecryptedMessageToSidebar updates peers[].Preview + Unread
// for an already-decrypted DirectMessage, runs the receiver-side
// file_announce registration, and is the entry point used by both
// the production inline-decrypt path and the regression test that
// drives non-active inbound announces with a synthetic message.
//
// Must be called outside r.mu — the function acquires it itself.
// gen is the peer's lifecycle generation as it was before the decrypt that
// produced msg. Decrypting is an RPC; a contact removed while it ran must not
// be brought back by the row this would write for it.
func (r *DMRouter) applyDecryptedMessageToSidebar(msg *DirectMessage, peerID domain.PeerIdentity, stamp peerStamp) {
	if msg == nil {
		return
	}

	isIncoming := msg.Sender != r.client.Address()

	r.mu.Lock()
	// The shared helper records the presence evidence and the order: unlike
	// the unread badge below, they are recorded on every incoming message —
	// startup replay and the open conversation are exactly the cases where
	// the peer demonstrably wrote to us.
	outcome := r.applyIncomingMessageLocked(peerID, *msg, stamp)
	if outcome != applyApplied && outcome != applyPreviewUnplaceable {
		r.mu.Unlock()
		if outcome == applyStale {
			// Something in this conversation was deleted while the message
			// was being decrypted. Which row that was is not knowable from
			// here, so the database is asked instead of guessing.
			if !r.recoverFromStaleApply(peerID, msg) {
				r.evictSeenRefs(directMessageRef(*msg))
			}
		}
		return
	}
	// Every incoming message that reaches this path is badged, with no
	// exception for the active peer. This function IS the not-on-screen
	// path: a caller that had the message on screen delivered it into the
	// open conversation and never got here. The case that made the old
	// exception wrong is the conversation SELECTED BUT NOT YET LOADED —
	// active by name, with nothing on screen to read — where skipping the
	// badge left the message invisible and uncounted, its id already
	// through the dedup gate.
	//
	// Startup replay is not suppressed either: with a set, the same id from
	// the startup read and from its own replayed event is one unread
	// message, while suppressing the replay loses the messages stored after
	// the read was taken.
	if isIncoming {
		r.markUnreadLocked(peerID, domain.MessageID(msg.ID))
	}
	r.mu.Unlock()

	// Register the receiver-side mapping for an inbound file_announce —
	// after the lifecycle guard above, never before it. Without this a
	// file announced into a background conversation would have no receiver
	// mapping until the user opened that chat, and the file tab would miss
	// it entirely.
	r.registerFileReceiveForLivePeer(msg, peerID, stamp)

	if outcome == applyPreviewUnplaceable {
		r.repairPreviewFromStore(peerID, msg.ID, directMessageRef(*msg))
	}
}

// fileOpLock returns the per-peer mutex that serializes file-transfer
// REGISTRATION against every path that CLEANS UP transfers.
//
// The version check and the registration cannot be one atomic step on their
// own: the check needs r.mu, the registration goes through the file bridge,
// and holding a domain mutex across an external component is forbidden. So
// the two are made atomic with respect to the cleanups instead — everything
// that removes transfers takes this lock, bumps the version under it, and
// only then cleans up, while a registration holds it from its check until
// the mapping exists. A registration that started earlier therefore either
// finishes before the cleanup begins, or finds the bumped version and stands
// down; it can no longer land in between and re-create what was just removed.
func (r *DMRouter) fileOpLock(peer domain.PeerIdentity) *sync.Mutex {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fileOpMu == nil {
		r.fileOpMu = make(map[domain.PeerIdentity]*sync.Mutex)
	}
	lock, ok := r.fileOpMu[peer]
	if !ok {
		lock = &sync.Mutex{}
		r.fileOpMu[peer] = lock
	}
	return lock
}

// withFileOps runs a transfer cleanup under the barrier.
//
// removedRows says whether rows actually left the conversation. Only then is
// the history counter moved, and it is moved HERE, under the barrier and
// before the cleanup, so a registration in flight sees the deletion rather
// than the state that preceded it. A cleanup that removed nothing — an ack
// for a row deleted long ago, a wipe that matched no message — must not move
// it: every false move marks a load or a decrypt that is perfectly current
// as stale, and sends it through recovery for nothing.
func (r *DMRouter) withFileOps(peer domain.PeerIdentity, removedRows bool, cleanup func()) {
	if peer.IsZero() {
		cleanup()
		return
	}
	lock := r.fileOpLock(peer)
	lock.Lock()
	defer lock.Unlock()

	if removedRows {
		r.mu.Lock()
		r.moveHistoryBackwardsLocked(peer)
		r.mu.Unlock()
	}

	cleanup()
}

// registerFileReceiveForLivePeer registers an inbound file announcement,
// unless the conversation moved while the message was being decrypted or
// loaded.
//
// Two things can have moved. gen is the peer's lifecycle generation: a
// contact removed since has had its transfers cleaned up, and registering
// this one would put a transfer back for a conversation that no longer
// exists. epoch is the peer's backwards-move counters: a message deleted or
// a thread wiped since means this announcement may name a row that is gone,
// and the generation says nothing about it — the contact is still there.
//
// Nothing is registered speculatively and rolled back afterwards. A rollback
// by message id cannot tell its own registration from an identical one made
// by a newer generation, and would take that one's downloaded file with it.
func (r *DMRouter) registerFileReceiveForLivePeer(msg *DirectMessage, peer domain.PeerIdentity, stamp peerStamp) {
	if msg == nil {
		return
	}
	// Held from the check until the mapping exists, so a cleanup cannot slip
	// in between and have this registration undo it.
	lock := r.fileOpLock(peer)
	lock.Lock()
	defer lock.Unlock()

	r.mu.RLock()
	_, alive := r.peers[peer]
	current := alive && r.stampIsCurrentLocked(peer, stamp)
	r.mu.RUnlock()
	if !current {
		// Either the conversation moved, or it is gone. A stamp alone does
		// not answer the second: a removal that is running right now bumps
		// the counters under this same barrier, and whoever waited for it
		// must find the row missing rather than register into a
		// conversation that no longer exists.
		return
	}
	r.tryRegisterFileReceive(msg)
}

// updatePreviewFromStore refreshes a peer from the chatlog on the
// new-message path. It reports whether the reconciliation applied — false
// means the caller should reopen its dedup gate so the message can be
// rediscovered — and a removed peer counts as applied: there is nothing left
// to rediscover.
func (r *DMRouter) updatePreviewFromStore(peer domain.PeerIdentity) bool {
	switch r.reconcilePeerFromStore(r.opContext(), peer, false, true) {
	case reconcileApplied, reconcilePeerGone:
		// Applied, or there is no conversation left to apply it to. Either
		// way the caller has nothing to undo.
		return true
	default:
		// Nothing was refreshed — a failed read, a contended peer, or a
		// client with no history at all. The caller reopens its dedup gate
		// so the message can be rediscovered.
		return false
	}
}

// reconcilePeerFromStore recomputes a peer's chatlog-derived state — preview,
// unread count and last-incoming evidence — and applies all three together.
//
// Two mechanisms keep it honest, and they answer different problems:
//
//   - the per-peer refresh lock ORDERS concurrent reconciliations. Two
//     deletions in one conversation run in their own goroutines, and without
//     it both could read, then apply in either order, leaving the older answer
//     on top;
//   - the revision ORDERS this reconciliation against the event path. The
//     queries are I/O and run outside r.mu, so a message arriving meanwhile
//     has already written values this read could not have seen. Its answer is
//     the newer one, so the read is repeated rather than applied.
//
// The three fields are applied in one critical section under one revision:
// accepting some and rejecting others would publish a mixture of two moments
// that never existed together.
//
// afterDelete says what an EMPTY conversation means. On the delete path it
// means the user removed the last row, so the preview is cleared and unread
// forced to zero; everywhere else it means the rows have not been written yet
// (a peer created from DM headers), and clearing would erase a badge that is
// about to be justified. Reports whether the store answered at all.
func (r *DMRouter) reconcilePeerFromStore(ctx context.Context, peer domain.PeerIdentity, afterDelete, waitForLock bool) reconcileOutcome {
	if r.client == nil {
		return reconcileRetry
	}
	if peer.IsZero() {
		// A malformed event — an unparseable sender — is not a removal. The
		// caller has to tell the two apart: "gone" means stop, this one
		// means nothing was reconciled and the message id must stay
		// rediscoverable.
		return reconcileRetry
	}

	// One reconciliation per peer at a time. Two deletions in one
	// conversation run in their own goroutines, and without this the slower
	// query would land last holding the older answer. It is the only
	// ordering this needs: a message arriving meanwhile merges idempotently
	// (a preview never moves backwards in time, an unread id is a set
	// member), so only the deletion — the one authoritative step backwards —
	// has to be serialized.
	//
	// The lock is taken only for a peer that still exists: creating one for a
	// removed conversation would leave an entry nobody prunes, and taking it
	// would serialize work that is about to be discarded anyway.
	lock, alive := r.peerRefreshLock(peer)
	if !alive {
		return reconcilePeerGone
	}
	if waitForLock {
		lock.Lock()
	} else if !lock.TryLock() {
		// Someone is already reconciling this peer. Waiting would hold the
		// caller — the shared delete sweep — behind two query timeouts it
		// has no budget for; the peer stays queued for the next tick.
		return reconcileBusy
	}
	defer lock.Unlock()

	// A reconciliation UPDATES a peer; it never creates one. The peer may
	// have been removed before this goroutine was even scheduled — the queue
	// is asynchronous, so no token taken here can see that — and creating the
	// row would put the deleted conversation back on the sidebar with its
	// last message in it. Callers that introduce a new conversation create
	// the peer themselves, before asking for the reconciliation.
	genBefore, observed := r.peerReconcileStart(peer)

	reader := r.chatHistory()
	if reader == nil {
		// No chatlog on this client at all. Nothing to reconcile against,
		// and nothing a retry would fix.
		return reconcileNoHistory
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	preview, err := r.client.FetchSinglePreview(readCtx, peer)
	cancel()
	if err != nil {
		// Transient chatlog error — leave the peer as it is rather than
		// wiping it on a flaky read, and ask to be called again.
		return reconcileRetry
	}

	lastIncoming, incomingResolved := r.fetchLastIncoming(ctx, peer)

	// The badge is re-derived only on the delete path, and only there
	// because it is the one place that has to be able to REMOVE ids: the
	// event stream carries no delivery status, so everywhere else it can
	// only add. This is also what heals a badge that drifted — an id the
	// user has since read elsewhere, say — since nothing else re-reads it.
	var unseen []domain.MessageID
	unseenResolved := true
	if afterDelete {
		unseen, unseenResolved = r.fetchUnseenIncoming(ctx, reader, peer)
		if unseenResolved {
			unseen, unseenResolved = r.keepUnwrittenUnread(ctx, reader, peer, unseen, observed.unreadIDs)
		}
	}

	if !incomingResolved || !unseenResolved {
		// Half a read is not a reconciliation: applying the preview while the
		// last-incoming query failed would leave the two describing different
		// conversations, and after a deletion nothing else re-reads this
		// peer. This covers the EMPTY conversation too — "no rows left" is a
		// claim about the same conversation, and it is the most destructive
		// one to get wrong.
		//
		// The three reads are three statements, not one database snapshot: a
		// row committed between them is visible to the later ones only. That
		// skew is bounded and self-healing — the event carrying that row
		// merges idempotently afterwards (preview by timestamp, last-incoming
		// by maximum, unread by set) — while the skew that would NOT heal,
		// this reconciliation lowering a value onto a peer that moved
		// meanwhile, is what the check below catches.
		return reconcileRetry
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.peerAliveLocked(peer, genBefore) {
		// The contact is gone — removed while this ran, or before it
		// started. Nothing to reconcile and nothing to retry.
		return reconcilePeerGone
	}

	if preview == nil {
		if !afterDelete {
			return reconcileApplied
		}
		// No rows left for this peer: the user just removed the last one. An
		// empty conversation cannot have unread messages, and nothing in the
		// history supports a last-online date — but this is a step BACKWARDS
		// like any other on the delete path, so it needs the same check that
		// nothing arrived while the queries ran. Wiping a message that landed
		// meanwhile would leave the sidebar blank for a message the database
		// holds, with nothing to re-read it.
		if !r.derivedStateMatchesLocked(peer, observed) {
			return reconcileRetry
		}
		r.peers[peer].Preview = ConversationPreview{PeerAddress: peer}
		r.peers[peer].LastIncomingAt = domain.OptionalTime{}
		r.replaceUnreadLocked(peer, unseen)
		r.moveHistoryBackwardsLocked(peer)
		return reconcileApplied
	}

	if afterDelete {
		// The deletion is the one authority allowed to move these backwards:
		// the message they described may be the row the user just removed.
		// It is therefore also the only path that can undo somebody else's
		// work, so it applies only if the values it read are still the ones
		// on screen. A message that landed while the queries ran is newer
		// than anything the deletion removed, and lowering onto it would
		// take the sidebar back to before it arrived.
		if !r.derivedStateMatchesLocked(peer, observed) {
			return reconcileRetry
		}
		// Whatever the store now calls the last row is the last row, including
		// one a peer dated into the future: the sidebar no longer orders by
		// that stamp, so an odd date is a wrong time shown next to the right
		// message rather than a ceiling nothing can beat.
		r.peers[peer].Preview = *preview
		r.peers[peer].LastIncomingAt = optionalTimeOrUnset(lastIncoming)
		r.replaceUnreadLocked(peer, unseen)
		// This assignment is itself a backwards move: a read that started
		// before it must not merge its older answer on top.
		r.moveHistoryBackwardsLocked(peer)
		return reconcileApplied
	}

	if r.backwardsEpoch[peer].history != observed.epochs.history {
		// Rows left this conversation while these queries ran. The writes
		// below only move forward, so applying an answer read before that
		// would put back exactly what was removed. Re-read.
		return reconcileRetry
	}
	// The preview is the one value here that a message arriving mid-read has
	// already answered better, so it is the one that defers. The other two
	// cannot be made wrong by an arrival — last-incoming takes the maximum and
	// the badge is a set — so they apply either way, and the reconciliation
	// still counts as applied: the caller's question is whether the sidebar
	// matches the chatlog, and a newer message on top of it is not a failure
	// to be retried.
	r.applyPreviewLocked(peer, *preview)
	r.noteIncomingAtLocked(peer, lastIncoming)
	return reconcileApplied
}

// chatHistoryReader is the chatlog surface the sidebar's derived state is
// read through. Narrow on purpose: these are the only questions the router
// asks of history, and an interface this size is one a test can stand in for
// — including standing in for a database that fails one read, or fails once
// and then recovers, which a working SQLite refuses to do on demand.
type chatHistoryReader interface {
	// LastIncomingAtFor is the newest non-future message the peer wrote.
	LastIncomingAtFor(ctx context.Context, peer domain.PeerIdentity, now time.Time) (time.Time, error)
	// LastIncomingAtPerPeer is the same question for every conversation.
	LastIncomingAtPerPeer(ctx context.Context, now time.Time) (map[domain.PeerIdentity]time.Time, error)
	// UnseenIncomingIDs is every conversation's unread ids as the database
	// sees them, and the only startup reader of delivery_status.
	UnseenIncomingIDs(ctx context.Context) (map[domain.PeerIdentity][]domain.MessageID, error)
	// UnseenIncomingIDsFor is one peer's. It is the only reconciliation the
	// badge gets after startup: the event stream carries no delivery status,
	// so it can only ever add.
	UnseenIncomingIDsFor(ctx context.Context, peer domain.PeerIdentity) ([]domain.MessageID, error)
	// StoredMessageStatuses is the delivery status of every one of these ids
	// the database holds; an absent id is one it does not hold at all. One
	// read serves both questions asked of it — "has the user read this
	// already", which a header cannot answer, and "is this id merely not
	// written yet", which the delete path must not mistake for "read".
	StoredMessageRefStatuses(ctx context.Context, refs []domain.MessageRef) (map[domain.MessageRef]domain.DeliveryStatus, error)
	// MessageSeq is where a message landed in the local arrival order, and
	// whether the store holds it at all. It is what makes a message learned
	// from the event stream comparable with the row already in the sidebar —
	// the event itself carries no such number. See previewSeqOf.
	MessageSeq(ctx context.Context, messageID domain.MessageID) (int64, bool, error)
}

// reconcileOutcome says what happened, because the three cases need different
// answers from the caller: a retry has to be scheduled, a gone peer must not
// be, and an applied result closes the matter. A bool collapsed the last two
// and let a deletion drop its retry.
type reconcileOutcome int

const (
	// reconcileApplied — the peer now matches what the chatlog said.
	reconcileApplied reconcileOutcome = iota
	// reconcileRetry — nothing was applied; the read has to be repeated.
	reconcileRetry
	// reconcilePeerGone — the conversation no longer exists. Nothing to do,
	// now or later.
	reconcilePeerGone
	// reconcileNoHistory — this client keeps no chatlog, so there is nothing
	// to reconcile against. Distinct from a failed read: retrying would
	// never succeed, and a caller that queued it would burn its whole budget
	// and then warn about a database that does not exist.
	reconcileNoHistory
	// reconcileBusy — another reconciliation holds this peer. Nothing was
	// read, so nothing failed; the caller may come back without spending an
	// attempt.
	reconcileBusy
)

// ensurePeerForReconcile creates the sidebar row for a conversation that is
// new to this process, so the reconciliation that follows has something to
// update. Reconciliation itself never creates: it runs asynchronously, so a
// row it created could be one the user removed while the work was queued.
// Introducing the conversation is the caller's decision and happens
// synchronously with the event that justifies it.
func (r *DMRouter) ensurePeerForReconcile(peer domain.PeerIdentity, gen uint64) {
	if peer.IsZero() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.peerGenUnchangedLocked(peer, gen) {
		// Removed since the caller started. Creating the row now would put
		// the deleted conversation back, and the reconciliation that follows
		// would find its own fresh generation perfectly consistent.
		return
	}
	r.tryEnsurePeerLocked(peer)
}

// derivedPeerState is the pair a deletion has to find unchanged before it may
// lower it. Comparing the VALUES rather than a counter keeps the check honest
// without a second bookkeeping field: these are exactly what the deletion is
// about to overwrite.
type derivedPeerState struct {
	preview      ConversationPreview
	lastIncoming domain.OptionalTime
	// unreadIDs is the badge set itself. The delete path needs it twice: to
	// tell "not written yet" from "read" (an id the database does not hold
	// at all), and to compare sets rather than sizes — one id dropped while
	// another arrives leaves the SIZE untouched, and a check on the size
	// would then wave through a reconciliation that drops the new id.
	unreadIDs map[domain.MessageID]struct{}
	// epochs are the peer's backwards-move counters as they were before the
	// queries. The delete path overwrites the badge AND the history-derived
	// values, so it checks both.
	epochs peerEpochs
}

// peerReconcileStart captures the lifecycle generation and the derived values
// as they are before the queries run.
func (r *DMRouter) peerReconcileStart(peer domain.PeerIdentity) (gen uint64, observed derivedPeerState) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	// The epoch is read outside the row check: a peer whose row is gone can
	// still have one, and reading zero for it would make a stale answer look
	// current.
	observed.epochs = r.backwardsEpoch[peer]
	if state, ok := r.peers[peer]; ok {
		observed.preview = state.Preview
		observed.lastIncoming = state.LastIncomingAt
		observed.unreadIDs = r.unreadSnapshotLocked(peer)
	}
	return r.peerGen[peer], observed
}

// derivedStateMatchesLocked reports whether the peer still holds the values
// the caller read before its queries. Callers hold r.mu.
func (r *DMRouter) derivedStateMatchesLocked(peer domain.PeerIdentity, observed derivedPeerState) bool {
	state, ok := r.peers[peer]
	if !ok {
		return false
	}
	if r.backwardsEpoch[peer] != observed.epochs {
		return false
	}
	return state.Preview == observed.preview &&
		state.LastIncomingAt == observed.lastIncoming &&
		maps.Equal(r.unreadIDs[peer], observed.unreadIDs)
}

// peerEpochs is the pair of backwards-move counters a peer carries. unread
// counts the moves that only lower the BADGE (mark-seen, the optimistic clear
// on opening a conversation); history counts the ones that remove ROWS
// (message deletion, conversation wipe, contact removal, identity reset) and
// therefore invalidate the preview and the last-incoming date as well.
//
// A history move implies an unread move — the deleted rows may be badged —
// so moveHistoryBackwardsLocked bumps both.
type peerEpochs struct {
	unread  uint64
	history uint64
}

// moveUnreadBackwardsLocked records that this peer's BADGE just moved
// backwards: a mark-seen, an optimistic clear. Callers hold r.mu.
func (r *DMRouter) moveUnreadBackwardsLocked(peer domain.PeerIdentity) {
	if peer.IsZero() {
		return
	}
	if r.backwardsEpoch == nil {
		r.backwardsEpoch = make(map[domain.PeerIdentity]peerEpochs)
	}
	epochs := r.backwardsEpoch[peer]
	epochs.unread++
	r.backwardsEpoch[peer] = epochs
}

// moveHistoryBackwardsLocked records that rows left this peer's conversation,
// which invalidates every chatlog-derived value it has — preview,
// last-incoming date and badge alike. Callers hold r.mu.
func (r *DMRouter) moveHistoryBackwardsLocked(peer domain.PeerIdentity) {
	if peer.IsZero() {
		return
	}
	if r.backwardsEpoch == nil {
		r.backwardsEpoch = make(map[domain.PeerIdentity]peerEpochs)
	}
	epochs := r.backwardsEpoch[peer]
	epochs.unread++
	epochs.history++
	r.backwardsEpoch[peer] = epochs
}

// peerEpochsOf reads a peer's counters, to be captured before a chatlog read
// and re-checked before its result is applied.
func (r *DMRouter) peerEpochsOf(peer domain.PeerIdentity) peerEpochs {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.backwardsEpoch[peer]
}

// peerGenUnchangedLocked reports whether the peer's lifecycle generation is
// still the one the caller captured before its slow work. Unlike
// peerAliveLocked it does NOT require the row to exist: a conversation new to
// this process has no row yet and must still be allowed to appear. Callers
// hold r.mu.
func (r *DMRouter) peerGenUnchangedLocked(peer domain.PeerIdentity, gen uint64) bool {
	return r.peerGen[peer] == gen
}

// peerAliveLocked reports whether the peer is still on the sidebar and still
// the same generation of it. Both halves are needed: the row answers a
// removal that happened before this reconciliation was scheduled, the
// generation answers one that happened while it ran and was followed by the
// contact being added back. Callers hold r.mu.
func (r *DMRouter) peerAliveLocked(peer domain.PeerIdentity, gen uint64) bool {
	if r.peerGen[peer] != gen {
		return false
	}
	_, alive := r.peers[peer]
	return alive
}

// applyPreviewLocked writes the conversation's last message onto the sidebar,
// and is the ONE rule every forward-moving path shares: the send echo, the
// live event, the startup seed and the post-message reconciliation all come
// through here.
//
// Ordering is by ARRIVAL SEQUENCE — where the row landed in the local chatlog
// — because that is the only order the two roads to this function share. The
// timestamp cannot do it: it is the SENDER's clock, and comparing against it
// is what used to drop live messages from the sidebar (a peer running behind
// wrote a message that read as older than the reply we had just sent; one
// running ahead was refused outright), leaving the badge counting a message
// the sidebar would not show. Nor can "whoever wrote last" do it: the node
// releases its lock across the SQLite write and publishes afterwards, a send
// applies its own echo from its own goroutine, and the event bus delivers
// asynchronously — so the later WRITE is not the later MESSAGE.
//
// A sequence of zero means "unknown" (see DirectMessage.Seq), and the two
// unknowns are not the same case:
//
//   - an incoming preview that cannot be placed does NOT displace one that
//     can. It has no claim to being the newer message, and a send whose own
//     row could not be located afterwards — a spent context, a database
//     hiccup, a row already deleted — would otherwise put its older text back
//     over a message that arrived while it was in flight. The cost of
//     refusing is a row that keeps the previous text until the next message
//     or reconciliation, with the badge already counting the new one;
//   - when NOTHING carries a sequence — a runtime with no chatlog to ask —
//     there is no order to respect, and the writer wins, as it did before the
//     field existed. Refusing there would freeze the sidebar on its first
//     message forever.
//
// The deletion does NOT come through here: it moves the preview BACKWARDS by
// definition, is the one authority allowed to, and carries its own
// compare-and-set over the values it read. Callers hold r.mu.
func (r *DMRouter) applyPreviewLocked(peer domain.PeerIdentity, preview ConversationPreview) previewApplyResult {
	state, ok := r.peers[peer]
	if !ok {
		return previewPeerGone
	}
	if preview.Seq == 0 {
		// Nothing to place this message by, so the row cannot come out of
		// this write ordered — whichever side is missing. Two cases, one
		// answer to the caller:
		//
		//   - the row is placed: the message is kept OFF it, because an
		//     unplaceable write would displace a message it cannot claim to
		//     be newer than;
		//   - the row is unplaced too: the message is written, because there
		//     is nothing to protect and a row has to show something — but the
		//     result is still an unordered row, which the next arrival would
		//     otherwise win by nothing more than the moment it was applied,
		//     and a slow answer holding a real sequence could walk in later
		//     and overwrite.
		//
		// Either way the store is asked, because only it can place the row.
		if state.Preview.Seq == 0 {
			state.Preview = preview
			return previewTakenUnplaced
		}
		return previewUnplaceable
	}
	if preview.Seq < state.Preview.Seq {
		return previewOlder
	}
	state.Preview = preview
	return previewTaken
}

// previewApplyResult separates the three answers, because they need different
// things from the caller. Only one of them is a problem to solve.
type previewApplyResult int

const (
	// previewTaken — the preview is on the row, and the row is ordered.
	previewTaken previewApplyResult = iota
	// previewTakenUnplaced — the preview is on the row, but neither it nor
	// what it replaced carries a sequence, so the row is not ordered against
	// anything: the next arrival would win by nothing more than the moment it
	// was applied. Written and repaired.
	previewTakenUnplaced
	// previewOlder — a placed preview lost to a placed one. Final and
	// correct: the sidebar already shows the later message.
	previewOlder
	// previewUnplaceable — the preview carries no sequence while the row
	// does, so the two cannot be ordered. The message may well be the newest
	// one in the conversation, and the badge has already counted it, so
	// leaving the row alone is only half an answer: the caller re-reads the
	// conversation from the store, which knows both which row is last and
	// where it landed. Without that re-read a single failed sequence lookup
	// would leave the old text on the row until the next message.
	previewUnplaceable
	// previewPeerGone — the contact was removed; there is no row to write to.
	previewPeerGone
)

// written reports whether the preview reached the row. Separate from
// needsRepair because the two questions have different answers for the same
// value: a preview can be written and still leave the row unordered.
func (p previewApplyResult) written() bool {
	return p == previewTaken || p == previewTakenUnplaced
}

// needsRepair reports whether the row came out of this write without an
// order, whether or not the write landed. The store is the only thing that
// can settle it.
func (p previewApplyResult) needsRepair() bool {
	return p == previewTakenUnplaced || p == previewUnplaceable
}

// fetchUnseenIncoming reads the peer's unread ids as the database sees them.
// The second result separates "the store answered" from "the store did not",
// because only the former may replace what is on screen.
func (r *DMRouter) fetchUnseenIncoming(ctx context.Context, reader chatHistoryReader, peer domain.PeerIdentity) ([]domain.MessageID, bool) {
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	ids, err := reader.UnseenIncomingIDsFor(readCtx, peer)
	cancel()
	if err != nil {
		return nil, false
	}
	return ids, true
}

// keepUnwrittenUnread adds back the badged ids the database does not hold at
// all.
//
// The header path badges a message as soon as the node reports it, which can
// be before its chatlog row is written — the preview path has the same rule
// and says so. Re-deriving the badge purely from the database would read
// "not in the unseen list" as "read", drop that id, and never get it back:
// the event stream cannot re-add it (the dedup gate has already seen it) and
// only another deletion re-reads delivery_status.
//
// An id the database DOES hold and does not report as unseen is genuinely
// read or gone, and stays dropped. The second result is false when the
// lookup failed, because a reconciliation applies all of its reads or none.
func (r *DMRouter) keepUnwrittenUnread(
	ctx context.Context,
	reader chatHistoryReader,
	peer domain.PeerIdentity,
	unseen []domain.MessageID,
	badged map[domain.MessageID]struct{},
) ([]domain.MessageID, bool) {
	if len(badged) == 0 {
		return unseen, true
	}
	inUnseen := make(map[domain.MessageID]struct{}, len(unseen))
	for _, id := range unseen {
		inUnseen[id] = struct{}{}
	}
	pending := make([]domain.MessageID, 0, len(badged))
	for id := range badged {
		if _, ok := inUnseen[id]; ok {
			continue
		}
		pending = append(pending, id)
	}
	if len(pending) == 0 {
		return unseen, true
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	refs := make([]domain.MessageRef, 0, len(pending))
	for _, id := range pending {
		refs = append(refs, domain.MessageRef{Topic: "dm", ID: string(id), Sender: peer.String(), Recipient: r.client.Address().String()})
	}
	statuses, err := reader.StoredMessageRefStatuses(readCtx, refs)
	cancel()
	if err != nil {
		return nil, false
	}
	for _, id := range pending {
		if _, stored := statuses[domain.MessageRef{Topic: "dm", ID: string(id), Sender: peer.String(), Recipient: r.client.Address().String()}]; stored {
			continue
		}
		unseen = append(unseen, id)
	}
	return unseen, true
}

// replaceUnreadLocked makes the badge exactly what the database reported.
// Used only where the caller has just verified that nothing moved under it —
// otherwise a message that arrived during the read would be dropped, and the
// event that carried it has already been consumed. Callers hold r.mu.
func (r *DMRouter) replaceUnreadLocked(peer domain.PeerIdentity, ids []domain.MessageID) {
	// Whatever this drops, a read still in flight may be holding. Only the
	// badge: the caller assigns the preview and the date itself, and bumps
	// the history counter when it does.
	r.moveUnreadBackwardsLocked(peer)
	delete(r.unreadIDs, peer)
	for _, id := range ids {
		r.markUnreadLocked(peer, id)
	}
	r.syncUnreadCountLocked(peer)
}

// fetchLastIncoming reads the peer's newest incoming message time from the
// chatlog. The second result separates "the store answered, and the answer is
// no incoming message" from "the store did not answer" — only the former is
// grounds for a caller to overwrite what it already knows.
//
// now is passed down: the store refuses rows dated after it, and skipping one
// does not skip the conversation — the honest message behind a forged future
// date is still the answer.
func (r *DMRouter) fetchLastIncoming(ctx context.Context, peer domain.PeerIdentity) (time.Time, bool) {
	reader := r.chatHistory()
	if reader == nil {
		return time.Time{}, false
	}
	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	at, err := reader.LastIncomingAtFor(readCtx, peer, r.now())
	cancel()
	if err != nil {
		return time.Time{}, false
	}
	return at, true
}

// updatePreviewFromCache fills an EMPTY preview from the loaded conversation.
// Used when updatePreviewFromStore failed but loadConversation had already
// populated the cache, so the row would otherwise show nothing at all.
//
// It may fill a gap; it may not overrule. The cache is the thread, ordered by
// created_at — the senders' clocks — so its last element is the last message
// CHRONOLOGICALLY, which is a different question from the one the sidebar
// asks. In the very case this whole path exists for (a peer whose clock lags,
// whose message arrived after our reply) the two answers disagree, and the
// cache's is the wrong one. A preview already on screen came from the store or
// from a live message, both of which know the arrival order; leaving it alone
// costs a stale row until the next message or the next reconciliation, while
// overruling it would put back exactly the symptom this ordering was changed
// to fix.
//
// Guards against the stale-peer race: if the user switched away (activePeer !=
// peer), activeMessages belong to a different conversation and must not be
// used to rebuild this peer's preview.
func (r *DMRouter) updatePreviewFromCache(peer domain.PeerIdentity) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activePeer != peer {
		return
	}
	if len(r.activeMessages) == 0 {
		return
	}
	// Whether it fills or defers is decided by the shared rule, not by a test
	// of its own. Messages loaded from history carry no sequence, so this
	// preview is unplaceable, and the rule lets it through only onto a row
	// that has nothing orderable on it. An earlier version asked "is the body
	// empty" instead and was wrong about the case that matters most: a row
	// whose last message did not decrypt — a missing sender key, a rotated one
	// — has an EMPTY body and a perfectly good sequence, and would have been
	// overwritten by a message the thread's own ordering happened to put last.
	last := r.activeMessages[len(r.activeMessages)-1]
	r.setPeerPreviewLocked(peer, last)
	// The evidence runs either way: it is a maximum, so the cache can raise it
	// without being able to move it backwards.
	r.notePeerLastIncomingFromCacheLocked(peer)
}

// notePeerLastIncomingFromCacheLocked spends the loaded conversation as
// presence evidence. The cache holds the whole thread, so the newest incoming
// message is available even when the last row is our own reply — the case that
// setPeerPreviewLocked alone cannot see. Callers hold r.mu.
func (r *DMRouter) notePeerLastIncomingFromCacheLocked(peer domain.PeerIdentity) {
	for i := len(r.activeMessages) - 1; i >= 0; i-- {
		if r.activeMessages[i].Sender != peer {
			continue
		}
		r.noteIncomingAtLocked(peer, r.activeMessages[i].Timestamp)
		break
	}
}

// seedOpeningConversation puts the one message an event carried into the
// conversation being opened, when the load that should have brought the whole
// conversation failed — so the user sees the message instead of a blank
// screen. It reports whether it did.
//
// The selection AND the generation are checked: a peer switch would have the
// seed overwrite the cache of the conversation now on screen, and a contact
// removed and added back is the same peer by name, so seeding would show a
// message from the old one.
func (r *DMRouter) seedOpeningConversation(peer domain.PeerIdentity, stamp peerStamp, msg DirectMessage) bool {
	r.mu.Lock()
	if r.activePeer != peer || !r.stampIsCurrentLocked(peer, stamp) {
		r.mu.Unlock()
		return false
	}
	r.cache.Load(peer, []DirectMessage{msg}, 0)
	r.refreshActiveMessagesLocked()
	// Shown at the end, but the open is NOT spent: one message is not the
	// conversation, and the load that does bring it is the open. The
	// message itself meets the reader like any arrival — read here, with the
	// end on screen, and left out of the open's read for that.
	r.requestScrollToEndLocked()
	seen := msg.Sender != r.client.Address() && r.admitArrivalLocked(peer, domain.MessageID(msg.ID))
	r.mu.Unlock()
	if seen {
		r.sendSeenReceipts(peer, []DirectMessage{msg})
	}
	return true
}

// reloadAndRefreshPreview runs loadConversation followed by
// updatePreviewFromStore. If loadConversation fails, the messageID is
// evicted from seenMessageIDs so repairUnreadFromHeaders can rediscover it.
// Returns false only when loadConversation fails (no messages loaded).
// Returns true when loadConversation succeeds, even if the subsequent
// preview refresh fails — the caller should still emit MessagesUpdated,
// because the conversation data is in cache. Nothing is left to read: the
// load itself read the conversation if it carried out its open, and met the
// reader with what it brought in otherwise.
// On partial success (load OK, preview fail), the message is already in
// cache so eviction is NOT performed — the dedup gate must stay closed
// to prevent redundant rediscovery on the next health poll.
func (r *DMRouter) reloadAndRefreshPreview(peerID domain.PeerIdentity, messageID string, refs ...domain.MessageRef) bool {
	if !r.loadConversation(peerID, r.peerEpochsOf(peerID)) {
		// Every caller of this helper treats false as "handled elsewhere":
		// one seeds the cache from the message it decrypted, another simply
		// ends its goroutine. Neither reads the store again, so the row is
		// owed one from here.
		r.queuePreviewRepair(peerID)
		if len(refs) > 0 {
			r.evictSeenRefs(refs...)
		} else {
			r.evictSeenMessages(messageID)
		}
		return false
	}
	if !r.updatePreviewFromStore(peerID) {
		// chatlog query failed, but messages are in cache. Build the preview
		// from the last cached message so a row with nothing on it shows
		// something. No eviction: the message is already loaded into cache,
		// so the dedup gate must remain closed.
		r.updatePreviewFromCache(peerID)
		// The cache cannot PLACE the row — its messages carry no sequence,
		// and the fallback refuses to overrule a row that is placed — so the
		// sidebar can be left showing the previous message with the new one
		// visible in the open conversation. This is what asks for it again.
		r.queuePreviewRepair(peerID)
	}
	return true
}

// messageGate is what this process remembers about one message id. Two facts,
// because they are reopened by different things.
type messageGate struct {
	serial uint64 // an old compaction cannot retire a reinserted reference
	ref    domain.MessageRef
	// handled — the message has been through onNewMessage or the header
	// repair and needs no rediscovery. This is the dedup gate, and a failed
	// apply REOPENS it: the work has to be tried again.
	handled bool
	// announced — the SOUND QUESTION IS SETTLED for this message: either it
	// rang, or something decided it should not and that decision is final.
	// Both readings matter, because the paths that handle a message without
	// ringing are ordinary: startup replay re-delivers old messages in
	// silence, the first header sync claims ids it must not announce, and a
	// deletion pins an id so re-deliveries are ignored. Recording only the
	// ring left those messages looking unannounced, so the next event for one
	// of them rang — for a message the badge was already counting.
	//
	// Eviction deliberately does NOT clear it: reopening the dedup gate asks
	// for the message to be TRIED again, not announced again.
	announced bool
}

// forgetMessageLocked drops everything remembered about an id. Used when the
// message itself is gone, where even the sound is moot. Callers hold r.mu.
func (r *DMRouter) forgetMessageLocked(id string) {
	if key, unique := r.uniqueSeenKeyLocked(id); unique {
		delete(r.seenMessageIDs, key)
	}
}

// evictSeenMessages reopens the dedup gate so a repair pass can rediscover
// these messages. Called when a fallback operation (updatePreviewFromStore,
// loadConversation) fails transiently — without this rollback the gate would
// permanently suppress the message.
//
// The entry itself survives if it carries anything the reopening does not
// undo, which today is the sound.
func (r *DMRouter) evictSeenMessages(ids ...string) {
	r.mu.Lock()
	for _, id := range ids {
		key, unique := r.uniqueSeenKeyLocked(id)
		if !unique {
			continue
		}
		id = key
		gate := r.seenMessageIDs[id]
		gate.handled = false
		if !gate.announced {
			delete(r.seenMessageIDs, id)
			continue
		}
		r.seenMessageIDs[id] = gate
	}
	r.mu.Unlock()
}

func (r *DMRouter) refreshPreviewForPeer(peer domain.PeerIdentity, messageIDs []string) {
	defer recoverLog("refreshPreviewForPeer")
	if !r.updatePreviewFromStore(peer) {
		// Preview load failed. The queue is what comes back for it; the
		// eviction is a hint for any later pass over the node's headers,
		// which is not scheduled by anything.
		r.queuePreviewRepair(peer)
		r.evictIncomingSeenRefs(peer, messageIDs...)
	}
	r.notify(UIEventSidebarUpdated)
}

func (r *DMRouter) repairUnreadFromHeaders(status NodeStatus) {
	me := r.client.Address()

	// ---------------------------------------------------------------
	// Phase 1 (short lock): capture flags and conversation generations.
	// The write lock is released before the O(N) header scan so that
	// Snapshot() callers (UI goroutine, 60 FPS) are not blocked for the
	// duration of the full iteration. Previously the entire loop ran
	// under r.mu.Lock, causing writer starvation and UI freezes.
	// ---------------------------------------------------------------
	r.mu.Lock()
	firstSync := !r.initialSynced
	checkRead := firstSync || r.seenRevision != 0
	if firstSync {
		r.initialSynced = true
	}
	// The first repair after startup used to skip the badge entirely,
	// because the badge was a counter and the startup snapshot had already
	// counted these messages. With a set that guard only causes losses: a
	// message the snapshot missed — or every message, when the snapshot
	// itself failed — would never be marked unread. Adding an id the set
	// already holds costs nothing, so the repair reports what it finds.
	//
	// DMHeaders carry no delivery_status, which is why the header path can
	// only ADD ids; removal stays with mark-seen and deletion. On the FIRST
	// sync that is not enough on its own: the node's topic may hold messages
	// this client read in an earlier session — a desktop reattaching to a
	// long-running node sees them all — and badging them again would undo
	// reads the database has already recorded. So on the first sync the
	// header only decides for messages the database does not know; for the
	// rest the database decides, through seedUnreadIDs.

	// The lifecycle generation of every peer we may touch, captured BEFORE
	// the header scan and the status read. Both happen outside the lock, and
	// a contact removed while they run must not be recreated by the row this
	// is about to write for it. peerGen starts at zero, so a conversation
	// that is new to this process compares equal and is created normally.
	genBefore := make(map[domain.PeerIdentity]uint64, len(r.peerGen))
	for peer, gen := range r.peerGen {
		genBefore[peer] = gen
	}
	epochBefore := make(map[domain.PeerIdentity]peerEpochs, len(r.backwardsEpoch))
	for peer, epochs := range r.backwardsEpoch {
		epochBefore[peer] = epochs
	}
	r.mu.Unlock()

	// ---------------------------------------------------------------
	// Phase 2: look up just the candidate headers under short read locks.
	// Allocation is proportional to the current headers, independent of
	// how much history has already been processed.
	seenCopy := r.handledHeaders(status.DMHeaders)
	// The action carries FACTS about the header — who wrote it, whether the
	// database already calls it read, whether the cache holds it — and not
	// the decisions that depend on which conversation is on screen. That
	// question is answered in phase 3, under the lock: `selected` was read
	// before the header scan and the stored-status query, and the user can
	// switch conversations while those run. Deciding here would classify a
	// message as visible after the user left it, which skips its badge for
	// good — its id goes through the dedup gate either way.
	type headerAction struct {
		ref           domain.MessageRef
		peer          domain.PeerIdentity
		id            string
		isIncoming    bool
		readInDB      bool
		inCache       bool
		firstSyncBeep bool
	}
	var actions []headerAction

	alreadyRead := map[domain.MessageRef]struct{}{}
	if checkRead {
		alreadyRead = r.alreadyReadHeaderIDs(r.opContext(), status.DMHeaders, me, seenCopy)
	}

	for i, header := range status.DMHeaders {
		if seenCopy[i] {
			continue
		}
		var peer domain.PeerIdentity
		isIncoming := false
		if header.Sender == me {
			peer = normalizePeer(header.Recipient)
		} else if header.Recipient == me {
			peer = normalizePeer(header.Sender)
			isIncoming = true
		} else {
			continue
		}

		_, readInDatabase := alreadyRead[headerMessageRef(header)]

		actions = append(actions, headerAction{
			ref:           headerMessageRef(header),
			peer:          peer,
			id:            header.ID,
			isIncoming:    isIncoming,
			readInDB:      readInDatabase,
			inCache:       r.cache.HasMessageRef(headerMessageRef(header)),
			firstSyncBeep: firstSync,
		})
	}

	// ---------------------------------------------------------------
	// Phase 3 (short lock): apply classified mutations.
	// ---------------------------------------------------------------
	hasNew := false
	needReload := false
	peerMessageIDs := make(map[domain.PeerIdentity][]string)
	rebuild := make(map[domain.PeerIdentity]struct{})
	var reloadMessageIDs []string

	r.mu.Lock()
	// The conversation that is on screen NOW, not the one that was when the
	// scan started. It also decides which conversation the reload below
	// belongs to.
	selected := r.activePeer
	for _, a := range actions {
		// Re-check under lock: another goroutine may have inserted the
		// same ID between Phase 1 snapshot and now.
		if r.seenMessageIDs[a.ref.Key()].handled {
			continue
		}
		onScreen := a.peer == selected && !selected.IsZero()
		incrementUnread := a.isIncoming && !onScreen && !a.readInDB
		triggerReload := onScreen && !a.inCache
		refreshSidebar := !a.peer.IsZero() && !onScreen
		triggerBeep := a.isIncoming && !a.readInDB && !a.firstSyncBeep && !onScreen
		if r.peerGen[a.peer] != genBefore[a.peer] {
			// The contact was removed while the scan ran. Creating the row
			// would put a deleted conversation back on the sidebar, and
			// there is nothing to recover: the conversation is gone.
			continue
		}
		if r.backwardsEpoch[a.peer] != epochBefore[a.peer] {
			// The badge moved backwards — a mark-seen, a deletion — while
			// the scan ran, so these ids may already be read or gone.
			// This runs ONCE per process (pollHealth is deferred from
			// initializeFromDB and has no other caller), so skipping would
			// drop the badge for the session; the peer is handed to the
			// database instead, which is the only thing that still knows.
			//
			// Except for the conversation whose end is on screen, which has
			// no badge to rebuild: the user is reading it, the mark-seen that
			// moved the counter is the receipt for these very messages, and a
			// rebuild would put a count on the chat in front of them. A reader
			// scrolled further up is a different case — what lands lands below
			// them, and the database is what knows which of it is unread.
			if !onScreen || !r.reader.atEnd || r.readerBackground {
				rebuild[a.peer] = struct{}{}
			}
			continue
		}
		if a.isIncoming && !r.tryEnsurePeerLocked(a.peer) {
			// Being removed: no row, and therefore no badge, no order and
			// no dedup entry either — the id is deliberately left OUT of
			// seenMessageIDs, because writing it off as handled while
			// nothing was applied is how a message disappears.
			continue
		}
		// Read before the mark, for the same reason as the live path.
		if triggerBeep && !r.seenMessageIDs[a.ref.Key()].announced {
			hasNew = true
		}
		r.markMessageRefHandledLocked(a.ref)

		if incrementUnread {
			r.markUnreadLocked(a.peer, domain.MessageID(a.id))
			r.promotePeerLocked(a.peer)
		}
		if triggerReload {
			needReload = true
			reloadMessageIDs = append(reloadMessageIDs, a.id)
		}
		// Skip the active peer from sidebar-only preview refresh — its
		// messages are handled by the loadConversation path below, which
		// has its own rollback via reloadMessageIDs. Running both in
		// parallel would cause refreshPreviewForPeer to evict IDs that
		// loadConversation already recovered, triggering duplicate
		// rediscovery and spurious UIEventBeep on the next health poll.
		if refreshSidebar {
			peerMessageIDs[a.peer] = append(peerMessageIDs[a.peer], a.id)
		}
	}
	r.scheduleSeenSweepLocked()
	r.mu.Unlock()

	for peer := range rebuild {
		// Outside the lock: this reads the database.
		_ = r.repairBadgeFromStore(peer)
	}

	for peer, ids := range peerMessageIDs {
		// Created before the goroutine is queued, for the same reason as on
		// the new-message path: a removal that completes first must not be
		// undone by a row the queued work creates for itself.
		r.ensurePeerForReconcile(peer, genBefore[peer])
		if !r.beginOp() {
			break
		}
		go func(peer domain.PeerIdentity, ids []string) {
			defer r.endOp()
			r.refreshPreviewForPeer(peer, ids)
		}(peer, ids)
	}

	if hasNew {
		r.notify(UIEventBeep)
	}

	if needReload && !selected.IsZero() {
		if r.loadConversation(selected, r.peerEpochsOf(selected)) {
			if !r.updatePreviewFromStore(selected) {
				// chatlog query failed, but messages are in cache.
				// Build the preview from the last cached message so the
				// sidebar stays current even when SQLite is transiently
				// unavailable.
				r.updatePreviewFromCache(selected)
			}
			r.notify(UIEventMessagesUpdated)
		} else {
			// Reload failed — the new messages are not in activeMessages.
			// Evict their IDs from seenMessageIDs so the next repair cycle
			// re-discovers them and retries the reload.
			r.evictIncomingSeenRefs(selected, reloadMessageIDs...)
		}
	}

	r.notify(UIEventSidebarUpdated)
}

func (r *DMRouter) clearPeerUnread(peer domain.PeerIdentity) {
	r.mu.Lock()
	r.clearUnreadLocked(peer)
	r.mu.Unlock()
}

// repairBadgeFromStore rebuilds a peer's badge from the database, for the
// path where opening the conversation failed.
//
// The snapshot the rollback restores is only as good as what was in memory
// when the conversation was opened, and at startup that can be nothing at
// all: the badge seed may not have applied yet, or may have skipped this peer
// precisely because the open was moving it. The database is the one place
// that still knows, and outside the delete path nothing else re-reads
// delivery_status.
//
// It REPLACES rather than unions, because a mark-seen that failed halfway
// still marked some ids seen in the database and a union would keep badging
// them. Two things are carried across the replacement: ids the database does
// not hold at all (badged from a header whose row has not landed) and ids
// that arrived while this was reading — additions move no counter, so the
// epoch check cannot see them, and the event that carried them has already
// been consumed by the dedup gate.
func (r *DMRouter) repairBadgeFromStore(peer domain.PeerIdentity) bool {
	reader := r.chatHistory()
	if reader == nil {
		// No history to rebuild from. Not a failure of this call, and not a
		// recovery either — the caller decides what that means for it.
		return true
	}
	before := r.peerEpochsOf(peer)
	badgedBefore := r.unreadSnapshot(peer)

	ctx, cancel := context.WithTimeout(r.opContext(), 2*time.Second)
	unseen, err := reader.UnseenIncomingIDsFor(ctx, peer)
	cancel()
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Msg("dm_router: could not rebuild the badge after a failed open")
		return false
	}

	unseen, ok := r.keepUnwrittenUnread(r.opContext(), reader, peer, unseen, badgedBefore)
	if !ok {
		return false
	}

	changed := false
	rebuilt := false
	r.mu.Lock()
	if _, alive := r.peers[peer]; alive && r.backwardsEpoch[peer] == before {
		rebuilt = true
		for id := range r.unreadIDs[peer] {
			if _, had := badgedBefore[id]; had {
				continue
			}
			// Added while the queries ran. Nothing else will re-add it.
			unseen = append(unseen, id)
		}
		had := len(r.unreadIDs[peer])
		r.replaceUnreadLocked(peer, unseen)
		changed = len(r.unreadIDs[peer]) != had
	}
	r.mu.Unlock()

	if changed {
		r.notify(UIEventSidebarUpdated)
	}
	if rebuilt {
		// The database can call unread what the reader of the open
		// conversation has on screen right now. See
		// rereadThroughReaderPosition.
		r.rereadThroughReaderPosition(peer)
	}
	return true
}

// unreadSnapshot is unreadSnapshotLocked for a caller that holds nothing.
func (r *DMRouter) unreadSnapshot(peer domain.PeerIdentity) map[domain.MessageID]struct{} {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.unreadSnapshotLocked(peer)
}

// restorePeerUnread puts back the set the optimistic clear removed, after the
// background mark-seen failed. The SET is restored rather than a count: the
// ids are what the next mark-seen has to work through, and a bare number
// would have to be reinvented from SQL.
func (r *DMRouter) restorePeerUnread(peer domain.PeerIdentity, ids map[domain.MessageID]struct{}) {
	if len(ids) == 0 {
		return
	}
	r.mu.Lock()
	r.restoreUnreadLocked(peer, ids)
	r.mu.Unlock()
	r.notify(UIEventSidebarUpdated)
}

// now reads THIS NODE'S clock, always in UTC. nil means production, where the
// clock is the wall clock; tests that reason about future or past timestamps
// install their own instead of sleeping.
//
// The deletion paths make decisions with it, which is why it matters that they
// go through here rather than calling time.Now so tests can advance
// local expiry windows independently of any sender's clock.
func (r *DMRouter) now() time.Time {
	if r.presenceClock == nil {
		// A router built as a bare struct literal — only tests do that, and
		// only the ones with no interest in time.
		return time.Now().UTC()
	}
	return r.presenceClock().UTC()
}

// deliverDecryptedMessage puts a freshly decrypted message where it belongs
// now that the decrypt has finished, and reports whether that was the open
// conversation.
//
// The "is this the conversation on screen" answer the caller had is as old as
// the decrypt, which is an RPC. If the user switched away while it ran, both
// halves of that answer are wrong: appending to the cache would splice this
// message into the OTHER peer's thread, and treating it as visible would skip
// its unread badge for good, because its id is already through the dedup
// gate. So the question is asked again here, against the cache as well as the
// selection, and a message that lost its place is delivered as a background
// arrival instead.
//
// false means "handled as background" — the caller still has to notify.
func (r *DMRouter) deliverDecryptedMessage(msg *DirectMessage, peerID domain.PeerIdentity, stamp peerStamp) bool {
	// All three questions in ONE critical section, and the LIFECYCLE one
	// first: a contact removed and added back carries a new generation, and
	// appending before that check leaves the old message sitting in the new
	// conversation's cache even though the sidebar write is refused. The
	// selection and the cache owner are checked here too — split apart, a
	// switch in between splices the message into the other peer's thread.
	// The cache has its own mutex and never calls back into the router, so
	// taking it here inverts no order.
	r.mu.Lock()
	gone := !r.peerGenUnchangedLocked(peerID, stamp.gen)
	stale := !gone && r.backwardsEpoch[peerID].history != stamp.epochs.history
	placement := cacheAppendRefused
	if !gone && !stale && r.activePeer == peerID && !peerID.IsZero() {
		placement = r.cache.AppendForPeer(peerID, *msg)
	}
	stillOpen := placement != cacheAppendRefused
	unplaceable := false
	seen := false
	if stillOpen {
		unplaceable = r.applyIncomingMessageLocked(peerID, *msg, stamp) == applyPreviewUnplaceable
		r.refreshActiveMessagesLocked()
		// No scroll request: a reader at the end is kept there by the list
		// itself, and one reading further up must not be pulled down.
		//
		// Only a message this delivery placed meets the reader. One the
		// cache already held was brought in by a reload while the decrypt
		// ran, and that reload met the reader with it already
		// (admitReloadedArrivalsLocked) — admitting it again would send a
		// second receipt, or badge a message already read.
		seen = placement == cacheAppendPlaced &&
			msg.Sender != r.client.Address() &&
			r.admitArrivalLocked(peerID, domain.MessageID(msg.ID))
	}
	r.mu.Unlock()

	if unplaceable {
		r.repairPreviewFromStore(peerID, msg.ID, directMessageRef(*msg))
	}
	if seen {
		r.sendSeenReceipts(peerID, []DirectMessage{*msg})
	}

	if gone {
		// The contact is gone: nothing to show and nothing to badge. It
		// counts as delivered so the caller does not fall back to the
		// sidebar path for a conversation that no longer exists.
		return true
	}
	if stale {
		// A row left this conversation while the message was being
		// decrypted, and which row it was is not knowable from a per-peer
		// counter. The database is asked rather than the message dropped:
		// its id is already through the dedup gate, so a wrong guess here
		// loses it for good. The conversation on screen is reloaded from
		// the same authority.
		recovered := r.recoverFromStaleApply(peerID, msg)
		// The reload puts the message in front of the reader and asks the
		// reader about it (loadConversation).
		if r.loadConversation(peerID, r.peerEpochsOf(peerID)) {
			r.notify(UIEventMessagesUpdated)
			r.notify(UIEventSidebarUpdated)
		} else {
			// The reload failed, so the message is not on screen either.
			// Nothing here can put it there, and the cache still belongs to
			// this peer, so re-selecting the conversation would not reload
			// it: the id goes back out of the dedup gate for the header
			// repair to find.
			recovered = false
		}
		if !recovered {
			r.evictSeenRefs(directMessageRef(*msg))
		}
		return true
	}
	if !stillOpen {
		r.applyDecryptedMessageToSidebar(msg, peerID, stamp)
		return false
	}
	r.registerFileReceiveForLivePeer(msg, peerID, stamp)
	return true
}

// peerStamp is what a slow step has to carry: the peer as it was when the
// work started. Two values, because they answer different questions — the
// contact may be gone (generation), or still there with the message that was
// being decrypted already deleted (history counter). Passing them as one
// value is what keeps a branch from checking half of it.
type peerStamp struct {
	gen    uint64
	epochs peerEpochs
}

// peerStampOf captures the pair before a decrypt, a fetch, or anything else
// that takes long enough for the conversation to move.
func (r *DMRouter) peerStampOf(peer domain.PeerIdentity) peerStamp {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return peerStamp{gen: r.peerGen[peer], epochs: r.backwardsEpoch[peer]}
}

// stampIsCurrentLocked reports whether the peer still is what the stamp says.
//
// Only the HISTORY half of the epoch is compared. Marking a conversation read
// bumps the unread counter and removes no rows, so it cannot make a message
// stale — comparing the whole pair would make opening a chat discard the
// messages arriving into it. Callers hold r.mu.
func (r *DMRouter) stampIsCurrentLocked(peer domain.PeerIdentity, stamp peerStamp) bool {
	return r.peerGenUnchangedLocked(peer, stamp.gen) &&
		r.backwardsEpoch[peer].history == stamp.epochs.history
}

// applyIncomingMessageLocked writes a decrypted message into the sidebar —
// preview, presence evidence, and conversation order — and reports whether it
// did.
//
// stamp is the peer as it was BEFORE the decrypt, which is an RPC. Two things
// can have moved since: the contact can be gone, and setPeerPreviewLocked
// creates the row it writes to, so the write would bring it back; or the
// message itself can have been deleted, which the generation cannot see —
// the contact is still there, and this write would put its preview, its
// last-online evidence and its badge back. Every branch that applies a
// decrypted message goes through here precisely so that one of them cannot
// forget the check: there are three, they look different, and the one that
// was missed was the one for the conversation on screen.
//
// Callers hold r.mu.
func (r *DMRouter) applyIncomingMessageLocked(peer domain.PeerIdentity, msg DirectMessage, stamp peerStamp) applyOutcome {
	if !r.peerGenUnchangedLocked(peer, stamp.gen) {
		return applyPeerGone
	}
	if r.backwardsEpoch[peer].history != stamp.epochs.history {
		return applyStale
	}
	previewResult := r.setPeerPreviewLocked(peer, msg)
	if _, ok := r.peers[peer]; !ok {
		// The row was refused: a removal is running, and the stamp cannot
		// see it — the counters it compares were already bumped by that
		// same removal.
		return applyPeerGone
	}
	r.promotePeerLocked(peer)
	if previewResult.needsRepair() {
		// Everything else about the message is recorded — badge, order,
		// presence — and only its place on the row is unknown. Say so, so the
		// caller asks the store rather than leaving the previous text there
		// with nothing scheduled to correct it.
		return applyPreviewUnplaceable
	}
	return applyApplied
}

// applyOutcome separates the two reasons a decrypted message is not applied,
// because they need opposite answers.
type applyOutcome int

const (
	// applyApplied — the message is on the sidebar.
	applyApplied applyOutcome = iota
	// applyPeerGone — the contact was removed while the message was being
	// decrypted. There is nothing to show and nothing to recover.
	applyPeerGone
	// applyStale — a row left this conversation while the message was being
	// decrypted. The counter is per-PEER, so it cannot say whether the
	// deleted row was this message or a different one — and dropping the
	// message on that ambiguity loses a live message whose id is already
	// through the dedup gate. The caller re-reads the conversation from the
	// database instead, which knows the answer exactly.
	applyStale
	// applyPreviewUnplaceable — the message IS on the sidebar in every way
	// except its text: the badge counts it and the conversation has moved to
	// the top, but its place in the arrival order could not be read, so it
	// could not be compared with the message already on the row. The caller
	// re-reads the conversation from the store, which knows both.
	applyPreviewUnplaceable
)

// applyOwnSentMessage puts a message we just sent on the sidebar, under the
// same guards every arriving message goes through.
//
// The send path used to write the preview directly, checking only whether the
// CONTACT still existed. That misses the other thing that moves while a send
// is in flight: rows leaving the conversation. A wipe, or a deletion of the
// very message being sent, would be undone a moment later by the echo — and
// the arrival sequence cannot separate the two, because SQLite hands out
// max(rowid)+1 and the row deleted from the end of the table gives its number
// to the next insert. What separates them is the epoch: a deletion bumps it,
// and an apply holding the older one is stale by construction.
//
// stamp must be the peer as it was BEFORE the send, not as it is now.
func (r *DMRouter) applyOwnSentMessage(to domain.PeerIdentity, sent DirectMessage, stamp peerStamp) {
	r.mu.Lock()
	outcome := r.applyIncomingMessageLocked(to, sent, stamp)
	r.mu.Unlock()

	switch outcome {
	case applyStale:
		// The conversation moved while the send was in flight. Which row
		// left is not knowable from here, so the database is asked.
		r.repairPreviewFromStore(to, sent.ID, directMessageRef(sent))
	case applyPreviewUnplaceable:
		// The message went out and was stored, but its place in the order
		// could not be read. Same answer, different reason.
		r.repairPreviewFromStore(to, sent.ID, directMessageRef(sent))
	case applyApplied, applyPeerGone:
	}
}

// repairPreviewFromStore re-reads the conversation because a message could not
// be placed in the arrival order (previewUnplaceable). The sequence lookup is
// the only thing that failed; the store answers a different question — which
// row is last, and where it landed — so it can settle what the message could
// not. Asynchronous like every other store read on this path: the caller is
// finishing a live message and must not wait on a database.
// previewRepairQueueRetries bounds how long a queued repair keeps asking. The
// sweep runs every few seconds, so this is about a minute of a database that
// cannot answer — well past the transient failure this exists for, and short
// of retrying a broken store until the process ends. Matches the delete
// path's own budget for the same reason.
const previewRepairQueueRetries = 12

func (r *DMRouter) repairPreviewFromStore(peer domain.PeerIdentity, messageID string, refs ...domain.MessageRef) {
	if r.chatHistory() == nil {
		// No store to ask. A runtime without a chatlog places nothing and can
		// repair nothing, and queueing work per message would be a treadmill
		// that never arrives anywhere.
		return
	}
	if !r.beginOp() {
		return
	}
	go func() {
		defer r.endOp()
		defer recoverLog("repairPreviewFromStore")
		if r.updatePreviewFromStore(peer) {
			r.notify(UIEventSidebarUpdated)
			return
		}
		// The read failed for the same reasons the sequence lookup did — a
		// database busy for longer than either two-second budget — so it is
		// handed to the sweep rather than dropped. The id also goes back
		// through the dedup gate, which is a hint for any later pass over the
		// node's headers, not a retry: nothing schedules another one.
		r.queuePreviewRepair(peer)
		if len(refs) > 0 {
			r.evictSeenRefs(refs...)
		} else {
			r.evictSeenMessages(messageID)
		}
	}()
}

// previewRepairEntry is one owed repair: what is left of its budget, and the
// token that says WHICH request it is. The token is what a sweep compares
// against when it is done reading — see retryPendingPreviewRepair.
type previewRepairEntry struct {
	attemptsLeft int
	token        uint64
}

// queuePreviewRepair records that a peer's sidebar row is still unplaced.
//
// A peer already in the queue keeps its remaining attempts but is given a NEW
// token, and that is the whole point of the token: the sweep releases the
// per-peer lock while it reads, so a message can arrive, fail to be placed and
// ask for a repair in that window. Without a token the request would be
// swallowed — the entry is already there, so nothing changes — and then
// deleted by the sweep that never saw the message, leaving the sidebar showing
// a snapshot from before it with nothing owed.
func (r *DMRouter) queuePreviewRepair(peer domain.PeerIdentity) {
	if peer.IsZero() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, alive := r.peers[peer]; !alive {
		// No row to repair. A conversation removed while the read ran must
		// not be queued: the sweep would find nothing and, worse, a
		// reconciliation is not allowed to create the peer it repairs.
		return
	}
	if r.pendingPreviewRepair == nil {
		r.pendingPreviewRepair = make(map[domain.PeerIdentity]previewRepairEntry)
	}
	r.previewRepairToken++
	entry, queued := r.pendingPreviewRepair[peer]
	if !queued {
		// The budget is NOT refreshed for a peer already in the queue: a
		// conversation being written to while the database is down would
		// otherwise renew it forever. An exhausted entry is deleted, so the
		// next message after that starts a fresh one.
		entry.attemptsLeft = previewRepairQueueRetries
	}
	entry.token = r.previewRepairToken
	r.pendingPreviewRepair[peer] = entry
}

// retryPendingPreviewRepair is one sweep of the unplaced rows, run from the
// same tick as the deletion's own owed reconciliations: same cause, same
// shape, same budget discipline. A peer that runs out of attempts is dropped
// with a warning — the row keeps a last message the store could not confirm,
// and saying so beats asking a broken database forever.
func (r *DMRouter) retryPendingPreviewRepair(ctx context.Context) {
	type owedRepair struct {
		peer  domain.PeerIdentity
		token uint64
	}

	r.mu.RLock()
	owed := make([]owedRepair, 0, len(r.pendingPreviewRepair))
	for peer, entry := range r.pendingPreviewRepair {
		owed = append(owed, owedRepair{peer: peer, token: entry.token})
		if len(owed) >= deleteReconcileSweepLimit {
			break
		}
	}
	r.mu.RUnlock()
	if len(owed) == 0 {
		return
	}

	sweepCtx, cancelSweep := context.WithTimeout(ctx, deleteReconcileSweepBudget)
	defer cancelSweep()

	for _, item := range owed {
		if sweepCtx.Err() != nil {
			// Out of tick. Whatever is left keeps its place in the queue and
			// its budget: these peers were never tried.
			return
		}
		// TryLock (waitForLock=false), for the same reason as the deletion
		// sweep: this goroutine is shared, and a peer already being
		// reconciled would hold it past any budget.
		outcome := r.reconcilePeerFromStore(sweepCtx, item.peer, false, false)
		if outcome == reconcileBusy {
			// Somebody else is reconciling this peer right now; their answer
			// is at least as fresh as ours would be. Not a failed attempt.
			continue
		}

		exhausted := false
		r.mu.Lock()
		entry, stillQueued := r.pendingPreviewRepair[item.peer]
		switch {
		case !stillQueued || entry.token != item.token:
			// Either the queue was cleared under us (the contact was
			// removed, the identity was reset), or a message arrived while
			// this read was in flight and asked for a repair of its own. The
			// answer just applied predates that request, so the entry stays
			// exactly as the newer request left it.
		case outcome == reconcileApplied || outcome == reconcilePeerGone:
			delete(r.pendingPreviewRepair, item.peer)
		default:
			// A failed read costs an attempt whether it failed at once or
			// spent this tick's remaining budget waiting: both are the
			// database not answering, and a timeout that cost nothing would
			// make the budget below unreachable — the queue would poll a hung
			// store for the life of the process.
			entry.attemptsLeft--
			if entry.attemptsLeft <= 0 {
				delete(r.pendingPreviewRepair, item.peer)
				exhausted = true
			} else {
				r.pendingPreviewRepair[item.peer] = entry
			}
		}
		r.mu.Unlock()

		switch {
		case exhausted:
			log.Warn().
				Str("peer", item.peer.String()).
				Msg("dm_router: gave up placing the conversation's last message; the sidebar keeps the row it has")
		case outcome == reconcileApplied:
			r.notify(UIEventSidebarUpdated)
		}
	}
}

// recoverFromStaleApply rebuilds a peer from the database after a decrypted
// message could not be applied because the conversation moved under it, and
// reports whether the rebuild is complete.
//
// Everything the apply would have done is redone from the one authority that
// knows what survived the deletion: the preview and the last-online evidence
// through the reconciliation, the badge through its own re-derivation from
// delivery_status, and — only if the database still holds this message — the
// promotion and the receiver mapping for a file announcement. If the message
// was the row that was deleted, none of that happens, which is the
// distinction the peer-level counter could not make.
//
// false means the rebuild is INCOMPLETE: a read failed, so this message is
// neither on screen nor counted, and its id must go back out of the dedup
// gate for the header repair to find.
func (r *DMRouter) recoverFromStaleApply(peer domain.PeerIdentity, msg *DirectMessage) bool {
	if !r.updatePreviewFromStore(peer) {
		// The caller puts the message id back through the dedup gate, which
		// nothing is scheduled to walk. The row itself is owed a re-read.
		r.queuePreviewRepair(peer)
		return false
	}
	if !r.repairBadgeFromStore(peer) {
		return false
	}

	// The stamp for the last step is taken BEFORE the question is asked, and
	// checked when the answer is used. A fresh stamp would be an answer
	// about the wrong moment: the contact can be removed, or this very
	// message deleted, while the query runs, and the work below would then
	// put a removed conversation back in the order and re-register a
	// transfer that was just cleaned up.
	commitStamp := r.peerStampOf(peer)
	stored, ok := r.messageStillStored(peer, msg)
	if !ok {
		return false
	}
	if !stored {
		r.notify(UIEventSidebarUpdated)
		return true
	}

	r.mu.Lock()
	_, alive := r.peers[peer]
	current := alive && r.stampIsCurrentLocked(peer, commitStamp)
	if current {
		// Promotion requires a LIVE row, not merely an unchanged stamp: a
		// peer with no row would be put back into peerOrder by it.
		r.promotePeerLocked(peer)
	}
	r.mu.Unlock()
	if !current {
		return false
	}
	r.registerFileReceiveForLivePeer(msg, peer, commitStamp)

	r.notify(UIEventSidebarUpdated)
	return true
}

// messageStillStored asks the database whether this message survived the
// deletion that made the apply stale. The second result is false when the
// question could not be answered at all.
func (r *DMRouter) messageStillStored(peer domain.PeerIdentity, msg *DirectMessage) (bool, bool) {
	if msg == nil || msg.ID == "" {
		return false, true
	}
	reader := r.chatHistory()
	if reader == nil {
		return false, true
	}
	ctx, cancel := context.WithTimeout(r.opContext(), 2*time.Second)
	statuses, err := reader.StoredMessageRefStatuses(ctx, []domain.MessageRef{directMessageRef(*msg)})
	cancel()
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Msg("dm_router: could not tell whether the arriving message survived the deletion")
		return false, false
	}
	_, held := statuses[directMessageRef(*msg)]
	return held, true
}

// setPeerPreviewLocked records msg as the newest row of the conversation and,
// when the peer is the one who wrote it, as presence evidence. Every path that
// learns of a new message goes through here: assigning Preview alone would
// leave LastIncomingAt behind on whichever path forgot it, and the symptom —
// a contact whose "last online" silently disappears — is invisible until
// someone reads the sidebar days later. Callers hold r.mu.
func (r *DMRouter) setPeerPreviewLocked(peer domain.PeerIdentity, msg DirectMessage) previewApplyResult {
	if !r.tryEnsurePeerLocked(peer) {
		return previewPeerGone
	}
	result := r.applyPreviewLocked(peer, ConversationPreview{
		PeerAddress: peer,
		Sender:      msg.Sender,
		Body:        msg.Body,
		Timestamp:   msg.Timestamp,
		Seq:         msg.Seq,
	})
	// The evidence is recorded even when the preview was refused as older:
	// they answer different questions, and last-incoming is a maximum that a
	// late message cannot walk backwards.
	if msg.Sender == peer {
		r.noteIncomingAtLocked(peer, msg.Timestamp)
	}
	return result
}

// noteIncomingAtLocked advances the peer's last-incoming stamp. Monotone by
// construction: history arriving out of order (startup replay, a relayed
// message that took the long way) must not walk the evidence backwards.
// Callers hold r.mu.
//
// A timestamp in the future is refused. It comes from the message, which
// means it comes from the SENDER's clock — the one party that gains from
// looking recently online — and the node applies the same rule to the
// durable field. Displaying what we refuse to persist would let a forged
// date win in the sidebar precisely because it was too dishonest to store.
func (r *DMRouter) noteIncomingAtLocked(peer domain.PeerIdentity, at time.Time) {
	if peer.IsZero() || at.IsZero() || at.After(r.now()) {
		return
	}
	if !r.tryEnsurePeerLocked(peer) {
		return
	}
	state := r.peers[peer]
	current := state.LastIncomingAt
	if current.Valid() && !at.After(current.Time()) {
		return
	}
	state.LastIncomingAt = domain.TimeOf(at)
}

// markUnreadLocked records one unseen incoming message. Idempotent: the same
// id twice is one unread message, whichever path reports it. Callers hold
// r.mu.
func (r *DMRouter) markUnreadLocked(peer domain.PeerIdentity, messageID domain.MessageID) {
	// Emptiness is the only rejection: the set is keyed by whatever id the
	// message carries, and refusing anything that is not a v4 UUID would
	// silently drop the badge for a peer whose ids come from an older build
	// or another implementation.
	if peer.IsZero() || messageID == "" {
		return
	}
	if r.unreadIDs == nil {
		r.unreadIDs = make(map[domain.PeerIdentity]map[domain.MessageID]struct{})
	}
	ids, ok := r.unreadIDs[peer]
	if !ok {
		ids = make(map[domain.MessageID]struct{})
		r.unreadIDs[peer] = ids
	}
	if _, already := ids[messageID]; already {
		return
	}
	ids[messageID] = struct{}{}
	r.syncUnreadCountLocked(peer)
}

// dropUnreadLocked forgets messages that are no longer unread — read, or
// deleted. Callers hold r.mu.
func (r *DMRouter) dropUnreadLocked(peer domain.PeerIdentity, messageIDs ...domain.MessageID) {
	if len(messageIDs) > 0 {
		// Bumped whether or not the set held these ids, because the move
		// that matters happened in the DATABASE: mark-seen wrote `seen`, the
		// deletion removed the row. At startup the in-memory set is empty by
		// construction — the badge seed is the first thing to fill it and it
		// has not landed yet — so a bump conditional on in-memory contents
		// would silently do nothing exactly when the seed is in flight, and
		// the pre-mark-seen answer would badge messages the user just read.
		r.moveUnreadBackwardsLocked(peer)
	}
	for _, id := range messageIDs {
		delete(r.unreadIDs[peer], id)
	}
	// The projection is republished even when the set was already empty: the
	// set is the value, the count is a view of it, and a view that can be off
	// is a badge nobody can explain.
	r.syncUnreadCountLocked(peer)
}

// clearUnreadLocked marks the whole conversation read. Callers hold r.mu.
func (r *DMRouter) clearUnreadLocked(peer domain.PeerIdentity) {
	// Unconditional, for the same reason as dropUnreadLocked: an empty set
	// in memory says nothing about what the database was just told.
	r.moveUnreadBackwardsLocked(peer)
	delete(r.unreadIDs, peer)
	r.syncUnreadCountLocked(peer)
}

// restoreUnreadLocked puts a previously cleared set back, for the optimistic
// clear whose background mark-seen failed. Callers hold r.mu.
func (r *DMRouter) restoreUnreadLocked(peer domain.PeerIdentity, ids map[domain.MessageID]struct{}) {
	if len(ids) == 0 {
		return
	}
	if _, alive := r.peers[peer]; !alive {
		// The conversation was removed while the mark-seen was in flight.
		// Restoring would leave ids nobody owns, and re-adding the contact
		// later would republish a badge for messages that no longer exist.
		return
	}
	if r.unreadIDs == nil {
		r.unreadIDs = make(map[domain.PeerIdentity]map[domain.MessageID]struct{})
	}
	// A UNION, not an assignment: messages may have arrived while the
	// optimistic clear was in flight, and replacing the set would drop them.
	current, ok := r.unreadIDs[peer]
	if !ok {
		current = make(map[domain.MessageID]struct{}, len(ids))
		r.unreadIDs[peer] = current
	}
	for id := range ids {
		current[id] = struct{}{}
	}
	r.syncUnreadCountLocked(peer)
}

// unreadSnapshotLocked copies the peer's unread set. Callers hold r.mu.
func (r *DMRouter) unreadSnapshotLocked(peer domain.PeerIdentity) map[domain.MessageID]struct{} {
	ids := r.unreadIDs[peer]
	if len(ids) == 0 {
		return nil
	}
	out := make(map[domain.MessageID]struct{}, len(ids))
	for id := range ids {
		out[id] = struct{}{}
	}
	return out
}

// syncUnreadCountLocked republishes the set size on the peer state the UI
// reads. The count is a projection; the set is the value. Callers hold r.mu.
func (r *DMRouter) syncUnreadCountLocked(peer domain.PeerIdentity) {
	count := len(r.unreadIDs[peer])
	// The empty-set cleanup runs even for a peer that no longer has a row:
	// leaving an orphan set behind is how a re-added contact inherits a badge
	// for messages that are long gone.
	if count == 0 {
		delete(r.unreadIDs, peer)
	}
	if state, ok := r.peers[peer]; ok {
		state.Unread = count
	}
}

// peerRefreshLock returns the per-peer recomputation mutex, creating it on
// first use. Held across SQL I/O, so it is never taken while r.mu is held.
func (r *DMRouter) peerRefreshLock(peer domain.PeerIdentity) (*sync.Mutex, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, alive := r.peers[peer]; !alive {
		return nil, false
	}
	if r.peerRefreshMu == nil {
		r.peerRefreshMu = make(map[domain.PeerIdentity]*sync.Mutex)
	}
	lock, ok := r.peerRefreshMu[peer]
	if !ok {
		lock = &sync.Mutex{}
		r.peerRefreshMu[peer] = lock
	}
	return lock, true
}

// tryEnsurePeerLocked creates the sidebar row if it is missing and reports
// whether the row exists afterwards.
//
// It can REFUSE: while a removal is running, the row it just dropped must not
// be born again behind it, or the cleanup that follows leaves the
// conversation half-deleted — a sidebar row with no history and transfers
// nobody will clean up. Every caller has to look at the answer; the ones that
// wrote to r.peers[peer] straight after the old void helper would panic on
// the refusal, and the ones that only added to unreadIDs or peerOrder would
// leave that state orphaned. Callers hold r.mu.
func (r *DMRouter) tryEnsurePeerLocked(peer domain.PeerIdentity) bool {
	if r.removals.removing(peer) {
		return false
	}
	if _, ok := r.peers[peer]; !ok {
		r.peers[peer] = &RouterPeerState{}
		r.peerOrder = append(r.peerOrder, peer)
	}
	return true
}

func (r *DMRouter) promotePeerLocked(peer domain.PeerIdentity) {
	if peer.IsZero() {
		return
	}
	filtered := r.peerOrder[:0]
	for _, item := range r.peerOrder {
		if item == peer {
			continue
		}
		filtered = append(filtered, item)
	}
	r.peerOrder = append([]domain.PeerIdentity{peer}, filtered...)
}

func (r *DMRouter) removePeerLocked(peer domain.PeerIdentity) {
	filtered := r.peerOrder[:0]
	for _, item := range r.peerOrder {
		if item == peer {
			continue
		}
		filtered = append(filtered, item)
	}
	r.peerOrder = filtered[:len(filtered):len(filtered)]
}

func (r *DMRouter) setSendStatus(s string) {
	r.mu.Lock()
	r.setSendStatusLocked(s)
	r.mu.Unlock()
}

func (r *DMRouter) setSendStatusLocked(s string) {
	r.sendStatus = s
	r.peerSendStatus.peer = domain.PeerIdentity{}
	r.peerSendStatus.text = ""
}

func (r *DMRouter) sendStatusLocked() string {
	if !r.peerSendStatus.peer.IsZero() && r.peerSendStatus.peer == r.activePeer {
		return r.peerSendStatus.text
	}
	return r.sendStatus
}

// setSendStatusNotify updates the send status and emits UIEventStatusUpdated.
// Consolidates the repeated lock→set→unlock→notify(UIEventStatusUpdated)
// pattern used in error/success paths of SendFileAnnounce.
func (r *DMRouter) setSendStatusNotify(s string) {
	r.setSendStatus(s)
	r.notify(UIEventStatusUpdated)
}

// RouterSnapshot is assembled from two independently-cached halves so a
// notify only pays for the half that changed:
//
//   - the DM half (dmSnapshotPart: peers / peerOrder / activeMessages),
//     refreshed by buildDMPartLocked on DM-data events;
//   - the monitor-owned NodeStatus half (cachedNS), refreshed by
//     refreshNodeStatusLocked on status events.
//
// composeSnapshotLocked stitches the cached halves with the live cheap
// scalars into the immutable RouterSnapshot stored for lock-free UI
// reads. The previous code deep-rebuilt BOTH halves on EVERY notify,
// which profiling flagged as a major allocation source (status-only
// updates re-copying activeMessages/peers; DM updates re-deep-copying
// the whole NodeStatus).

// buildDMPartLocked clones the DM-owned collections into an immutable
// half. Allocates a fresh peers map (with per-entry *RouterPeerState
// clones) + peerOrder + activeMessages slices; called only when DM data
// actually changed. Also bumps dmGen: this is the only producer of a DM
// half, so the revision is moved here rather than at the two assignment
// sites (see the field).
func (r *DMRouter) buildDMPartLocked() dmSnapshotPart {
	r.dmGen++
	peersCopy := make(map[domain.PeerIdentity]*RouterPeerState, len(r.peers))
	totalUnread := 0
	for k, v := range r.peers {
		totalUnread += v.Unread
		clone := *v
		peersCopy[k] = &clone
	}
	return dmSnapshotPart{
		TotalUnread:    totalUnread,
		Peers:          peersCopy,
		PeerOrder:      append([]domain.PeerIdentity(nil), r.peerOrder...),
		ActiveMessages: append([]DirectMessage(nil), r.activeMessages...),
	}
}

// refreshNodeStatusLocked re-reads the monitor-owned NodeStatus half.
// The monitor returns a deep copy, so the cached value is independent
// of live state and safe to share across composed snapshots. Called
// only on status-domain notifies.
func (r *DMRouter) refreshNodeStatusLocked() {
	if r.statusMonitor != nil {
		r.cachedNS = r.statusMonitor.NodeStatus()
	}
}

// composeSnapshotLocked assembles a RouterSnapshot from the two cached
// halves. Pure field assembly — it shares the halves' backing arrays
// (both immutable) rather than deep-copying, so this is cheap regardless
// of which half last changed. CacheReady is recomputed here because the
// conversation cache is guarded by its own mutex.
func (r *DMRouter) composeSnapshotLocked(gen uint64) RouterSnapshot {
	dm := r.cachedDMPart
	return RouterSnapshot{
		Generation: gen,
		// The DM half's own revision, so a consumer whose cache is derived
		// from Peers / PeerOrder / ActiveMessages can skip the ~2-3 notifies
		// a second that change neither.
		DMGeneration: r.dmGen,
		// Cheap scalars read live under r.mu so a status-only notify
		// (which refreshes neither half's collections) still reflects a
		// sendStatus / selection flip.
		ActivePeer:   r.activePeer,
		PeerClicked:  r.peerClicked,
		UnreadMarker: r.reader.marker,
		SendStatus:   r.sendStatusLocked(),
		MyAddress:    r.client.Address(),
		// Expensive collections shared from the cached DM half.
		TotalUnread:    dm.TotalUnread,
		Peers:          dm.Peers,
		PeerOrder:      dm.PeerOrder,
		ActiveMessages: dm.ActiveMessages,
		CacheReady:     !r.reader.contentPending && !r.activePeer.IsZero() && r.cache.MatchesPeer(r.activePeer),
		// Monitor-owned half, refreshed only on status notifies.
		NodeStatus: r.cachedNS,
	}
}

// buildSnapshotLocked rebuilds BOTH halves and composes — the full
// rebuild used at construction (initial seed). Per-event notifies use
// the targeted single-half refresh in notify().
func (r *DMRouter) buildSnapshotLocked(gen uint64) RouterSnapshot {
	r.cachedDMPart = r.buildDMPartLocked()
	r.refreshNodeStatusLocked()
	return r.composeSnapshotLocked(gen)
}

// deepCopyNodeStatus creates an independent copy of NodeStatus with all
// reference types (maps, slices, the AggregateStatus pointer) cloned.
// Without this, the lock-free Snapshot() path would expose live maps to
// the UI while ebus handlers mutate them under r.mu — a concurrent map
// read/write panic.
//
// Timestamp optionality is expressed via domain.OptionalTime (a value
// type) in every snapshot-visible struct (PeerHealth, CaptureSession,
// DirectMessage, PendingMessage). Copying those structs by value is a
// true deep copy of the timestamp state — there are no shared *time.Time
// pointers that could alias monitor-owned memory. New optional-time
// fields added to these structs need no plumbing change here.
func deepCopyNodeStatus(src NodeStatus) NodeStatus {
	dst := src // shallow copy of all scalar fields

	// Maps — must be cloned to avoid aliasing live state. Values are
	// value-types (or value-type snapshots like CaptureSession), so the
	// per-entry assignment is a deep copy.
	if src.Contacts != nil {
		dst.Contacts = make(map[string]Contact, len(src.Contacts))
		for k, v := range src.Contacts {
			dst.Contacts[k] = v
		}
	}
	if src.ReachableIDs != nil {
		dst.ReachableIDs = make(map[domain.PeerIdentity]bool, len(src.ReachableIDs))
		for k, v := range src.ReachableIDs {
			dst.ReachableIDs[k] = v
		}
	}
	// Presence values are plain structs, so the per-entry copy is fully
	// independent of monitor-owned memory — the same contract the map above
	// satisfies. Nil stays nil: an absent presence set means the node has not
	// answered yet, and materialising an empty map here would turn that into
	// "every contact is unknown", which is a different claim.
	dst.Presence = src.Presence.Clone()
	if src.CaptureSessions != nil {
		dst.CaptureSessions = make(map[domain.ConnID]CaptureSession, len(src.CaptureSessions))
		for k, v := range src.CaptureSessions {
			dst.CaptureSessions[k] = v
		}
	}

	// Pointers — clone the pointed-to struct (nil = "node does not
	// support this command yet" / "not sampled yet"). The sampler/probe
	// always assign a fresh pointer rather than mutating in place, but
	// cloning keeps the snapshot fully independent and matches the
	// AggregateStatus contract.
	if src.AggregateStatus != nil {
		clone := *src.AggregateStatus
		dst.AggregateStatus = &clone
	}
	if src.ResourceUsage != nil {
		clone := *src.ResourceUsage
		dst.ResourceUsage = &clone
	}

	// Slices — append(nil, src...) creates an independent backing array.
	// All element types are value types (domain.OptionalTime et al.), so
	// the element copy is complete.
	dst.Services = append([]string(nil), src.Services...)
	dst.Capabilities = append([]string(nil), src.Capabilities...)
	dst.Peers = append([]string(nil), src.Peers...)
	dst.Messages = append([]string(nil), src.Messages...)
	dst.MessageIDs = append([]string(nil), src.MessageIDs...)
	dst.DirectMessageIDs = append([]string(nil), src.DirectMessageIDs...)
	dst.Gazeta = append([]string(nil), src.Gazeta...)
	dst.PeerHealth = append([]PeerHealth(nil), src.PeerHealth...)
	dst.DirectMessages = append([]DirectMessage(nil), src.DirectMessages...)
	dst.DMHeaders = append([]DMHeader(nil), src.DMHeaders...)
	dst.PendingMessages = append([]PendingMessage(nil), src.PendingMessages...)
	dst.DeliveryReceipts = append([]DeliveryReceipt(nil), src.DeliveryReceipts...)

	return dst
}

// notify builds a fresh snapshot under Lock, stores it atomically, and
// sends a UIEvent. The Lock acquisition is safe because every call site
// invokes notify() AFTER releasing r.mu — there is no nested-lock risk.
//
// This design makes Snapshot() completely lock-free: the UI goroutine
// never competes with writers for r.mu, eliminating the RWMutex
// writer-preference starvation that caused permanent UI freezes during
// ebus event bursts.
//
// If the channel is full, a per-event background retry with exponential
// backoff (50ms → 100ms → 200ms) ensures the event is eventually
// delivered. Atomic counter caps concurrent retry goroutines at 8.
func (r *DMRouter) notify(eventType UIEventType) {
	// Refresh ONLY the snapshot half whose domain changed, then
	// recompose. The previous code deep-rebuilt both halves on every
	// notify; profiling showed that as a major allocation source
	// (status-only updates re-copying activeMessages/peers, DM updates
	// re-deep-copying the whole NodeStatus). Once composed the snapshot
	// is immutable and stored via atomic.Pointer for lock-free UI reads.
	r.mu.Lock()
	gen := r.snapGen.Add(1)
	switch eventType {
	case UIEventStatusUpdated:
		// NodeStatus-domain change (resource sample, peer-health delta,
		// aggregate counters). DM data is unchanged — reuse cachedDMPart.
		r.refreshNodeStatusLocked()
	case UIEventBeep:
		// Pure UI signal, no data change — reuse both cached halves.
	default:
		// DM-data change (UIEventMessagesUpdated / UIEventSidebarUpdated).
		// NodeStatus is unchanged — reuse cachedNS.
		r.cachedDMPart = r.buildDMPartLocked()
	}
	snap := r.composeSnapshotLocked(gen)
	r.snapCache.Store(&routerSnapshotCache{gen: gen, snap: snap, contentPending: r.reader.contentPending})
	r.mu.Unlock()

	r.emitUIEvent(eventType)
}

// NotifyStatusDomainChanged is the lightweight analogue of
// NotifyStatusChanged: instead of deep-copying the whole NodeStatus, it
// patches just the one field the monitor reports as changed and recomposes.
// Profiling flagged deepCopyNodeStatus (PeerHealth ~19MB, the since-removed
// KnownIDs ~11MB per
// copy) as the dominant allocator under a status-event storm on a large mesh;
// resource/traffic/route/identity/aggregate events each touch a single field,
// so re-cloning the rest is pure waste.
//
// The monitor field snapshot is taken INSIDE r.mu so read + patch + store is
// one atomic update ordered against the full NotifyStatusChanged path. Both
// take r.mu first and the monitor lock second (NodeStatus / *Snapshot), so a
// fresher cachedNS published by a full rebuild between the snapshot and the
// patch can never be clobbered by a stale field — which for PeerHealth would
// roll back not just byte counters but State/Connected/conn rows. The lock
// order (r.mu outer, monitor lock inner) matches the full path, so there is no
// inversion: the monitor never holds its lock while calling back into the
// router. An unknown domain falls back to a full refresh so a forgotten wiring
// degrades to correct-but-slow rather than publishing a stale snapshot.
//
// Each patch replaces the field's reference (pointer/slice/map header) rather
// than mutating it, so already-composed snapshots that share the old backing
// store are untouched (copy-on-write); the pre-cloned snapshots from the
// monitor keep the new store independent of monitor-owned memory.
func (r *DMRouter) NotifyStatusDomainChanged(d NodeStatusDomain) {
	if r.statusMonitor == nil {
		return
	}

	r.mu.Lock()
	gen := r.snapGen.Add(1)
	switch d {
	case NodeStatusDomainResourceUsage:
		r.cachedNS.ResourceUsage = r.statusMonitor.ResourceUsageSnapshot()
	case NodeStatusDomainPeerHealth:
		r.cachedNS.PeerHealth = r.statusMonitor.PeerHealthSnapshot()
	case NodeStatusDomainReachableIDs:
		r.cachedNS.ReachableIDs = r.statusMonitor.ReachableIDsSnapshot()
		// Presence is NOT copied here any more. The two used to be refreshed
		// from one routing generation, so patching one without the other was a
		// real inconsistency — but they were deliberately split: presence now
		// has its own event (NodeStatusDomainContactPresence), because most of
		// what moves it is not a routing event at all. Copying it on this event
		// would reintroduce the coupling the split removed, and would do it
		// while holding a generation this event knows nothing about.
	case NodeStatusDomainPresence:
		r.cachedNS.Contacts = r.statusMonitor.Contacts()
	case NodeStatusDomainContactPresence:
		// Both halves, from one read. Nothing here orders anything — this
		// cache is not the monitor's state and no update to it is ever
		// refused — but the snapshot composed from it below is handed to every
		// reader, and a set patched in without its generation makes that
		// snapshot label one projection with another's number.
		r.cachedNS.Presence, r.cachedNS.PresenceGeneration = r.statusMonitor.PresenceSnapshot()
	case NodeStatusDomainKnownIDs:
		r.cachedNS.KnownIDsVersion = r.statusMonitor.KnownIDsVersion()
	case NodeStatusDomainAggregate:
		r.cachedNS.AggregateStatus, r.cachedNS.CheckedAt = r.statusMonitor.AggregateStatusSnapshot()
	default:
		r.refreshNodeStatusLocked()
	}
	snap := r.composeSnapshotLocked(gen)
	r.snapCache.Store(&routerSnapshotCache{gen: gen, snap: snap, contentPending: r.reader.contentPending})
	r.mu.Unlock()

	r.emitUIEvent(UIEventStatusUpdated)
}

// emitUIEvent delivers a UIEvent to the UI channel, falling back to a
// bounded set of deferred retry goroutines when the channel is momentarily
// full so no event type is silently lost. Shared by notify() and the
// resource-only fast path.
func (r *DMRouter) emitUIEvent(eventType UIEventType) {
	ev := UIEvent{Type: eventType}
	select {
	case r.uiEvents <- ev:
		return
	default:
	}

	// Channel full — launch a per-event retry so no event type is lost.
	const maxRetryGoroutines = 8
	if r.uiOverflowCount.Add(1) > int64(maxRetryGoroutines) {
		r.uiOverflowCount.Add(-1)
		log.Warn().Int("event", int(eventType)).Msg("UIEvent overflow: too many pending retries, dropping event")
		return
	}
	log.Warn().Int("event", int(eventType)).Msg("UIEvent channel full, scheduling deferred retry")
	go func() {
		defer r.uiOverflowCount.Add(-1)
		delay := 50 * time.Millisecond
		for i := 0; i < 3; i++ {
			time.Sleep(delay)
			select {
			case r.uiEvents <- ev:
				return
			default:
			}
			delay *= 2 // 50ms → 100ms → 200ms
		}
		log.Warn().Int("event", int(eventType)).Msg("UIEvent retry exhausted after 3 attempts")
	}()
}

func recoverLog(label string) {
	if r := recover(); r != nil {
		log.Error().Interface("panic", r).Str("label", label).Msg("recovered panic in DMRouter")
	}
}

func (r *DMRouter) markMessageRefHandledLocked(ref domain.MessageRef) {
	if ref.ID == "" {
		return
	}
	key := ref.Key()
	if _, present := r.seenMessageIDs[key]; !present {
		r.seenSinceSweep++
	}
	r.seenSerial++
	r.seenMessageIDs[key] = messageGate{serial: r.seenSerial, ref: ref, handled: true, announced: true}
}

func (r *DMRouter) uniqueSeenKeyLocked(idOrKey string) (string, bool) {
	key, count := "", 0
	for candidate, gate := range r.seenMessageIDs {
		if gate.ref.ID == idOrKey {
			key = candidate
			count++
		}
	}
	return key, count == 1
}

// Header repair names only incoming peer→self messages, so both endpoints
// are known without resolving a raw ID against unrelated conversations.
func (r *DMRouter) evictIncomingSeenRefs(peer domain.PeerIdentity, ids ...string) {
	refs := make([]domain.MessageRef, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, domain.MessageRef{Topic: "dm", ID: id, Sender: peer.String(), Recipient: r.client.Address().String()})
	}
	r.evictSeenRefs(refs...)
}

// Exact references and legacy wire ids have separate APIs. An attacker-selected
// wire id must never be interpreted as an already-encoded key for another row.
func (r *DMRouter) evictSeenRefs(refs ...domain.MessageRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ref := range refs {
		key := ref.Key()
		gate, exists := r.seenMessageIDs[key]
		if !exists {
			continue
		}
		gate.handled = false
		if !gate.announced {
			delete(r.seenMessageIDs, key)
		} else {
			r.seenMessageIDs[key] = gate
		}
	}
}
