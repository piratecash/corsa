package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

type Frame struct {
	Type                   string `json:"type"`
	Version                int    `json:"version,omitempty"`
	MinimumProtocolVersion int    `json:"minimum_protocol_version,omitempty"`
	Client                 string `json:"client,omitempty"`
	Node                   string `json:"node,omitempty"`
	Network                string `json:"network,omitempty"`
	Listener               string `json:"listener,omitempty"`
	// AdvertisePort is the self-reported listening port. It is the only
	// authoritative wire source of the peer's listening port: the host is
	// never carried on the wire (the receiver takes it from the observed
	// TCP address), and the inbound TCP source port must NEVER be reused
	// as a listening port.
	// Canonical wire shape is a JSON integer in the inclusive range
	// 1..65535. Any other shape (a JSON string included), a missing field,
	// a null, or a value outside 1..65535 collapses to the zero PeerPort
	// sentinel (see domain.PeerPort.UnmarshalJSON), which callers combine
	// with IsValid() to fall back to config.DefaultPeerPort. omitempty on
	// the writer side makes "no port set" and "field absent" the same
	// thing on the wire.
	AdvertisePort domain.PeerPort `json:"advertise_port,omitempty"`
	NodeType      string          `json:"node_type,omitempty"`
	ClientVersion string          `json:"client_version,omitempty"`
	ClientBuild   int             `json:"client_build,omitempty"`
	Services      []string        `json:"services,omitempty"`
	Networks      []string        `json:"networks,omitempty"` // self-declared reachable network groups (hello frame)
	Address       string          `json:"address,omitempty"`
	Recipient     string          `json:"recipient,omitempty"`
	// ReceiptSender names the AUTHOR of the receipt an ack_delete
	// (AckType "receipt") refers to. Without it an ack names only
	// recipient+id+status, which two receipts can share when one of them
	// is forged — and the holder then deletes both, the genuine one
	// included. Required for receipt acknowledgments: senders
	// gate it on the peer advertising that version, because the field is
	// covered by the signature and an older verifier computes the
	// payload without it.
	ReceiptSender string          `json:"receipt_sender,omitempty"`
	ReceiptProof  string          `json:"receipt_proof,omitempty"` // exact signature of the acknowledged receipt
	PubKey        string          `json:"pubkey,omitempty"`
	BoxKey        string          `json:"boxkey,omitempty"`
	BoxSig        string          `json:"boxsig,omitempty"`
	Peers         []string        `json:"peers,omitempty"`
	XORContacts   json.RawMessage `json:"xor_contacts,omitempty"`
	Identities    []string        `json:"identities,omitempty"`
	Presence      []PresenceFrame `json:"presence,omitempty"`
	// PresenceGeneration numbers the projection above within the answering
	// node's process, starting at 1. It exists so two readers of the same
	// projection can tell which of them holds the later picture — see
	// Service.PresenceSnapshotAt.
	//
	// A COUNTER and not a timestamp: a wall clock ties (Windows advances it in
	// steps longer than a projection takes) and can step backwards, and either
	// makes a genuinely newer projection look stale.
	//
	// Zero means no projection has run yet, which is NOT the same as an empty
	// projection. The number describes the WHOLE set, never a single row.
	PresenceGeneration uint64 `json:"presence_generation,omitempty"`
	// FirstHopGuards and FirstHopGuardStats answer fetch_first_hop_guards.
	// Local frame only — see first_hop_guard_frame.go.
	FirstHopGuards     []FirstHopGuardFrame     `json:"first_hop_guards,omitempty"`
	FirstHopGuardStats *FirstHopGuardStatsFrame `json:"first_hop_guard_stats,omitempty"`
	Contacts           []ContactFrame           `json:"contacts,omitempty"`
	Topic              string                   `json:"topic,omitempty"`
	ID                 string                   `json:"id,omitempty"`
	IDs                []string                 `json:"ids,omitempty"`
	PendingIDs         []string                 `json:"pending_ids,omitempty"`
	PendingMessages    []PendingMessageFrame    `json:"pending_messages,omitempty"`
	Item               *MessageFrame            `json:"item,omitempty"`
	Receipt            *ReceiptFrame            `json:"receipt,omitempty"`
	Messages           []MessageFrame           `json:"messages,omitempty"`
	Receipts           []ReceiptFrame           `json:"receipts,omitempty"`
	Notices            []NoticeFrame            `json:"notices,omitempty"`
	PeerHealth         []PeerHealthFrame        `json:"peer_health,omitempty"`
	Subscriber         string                   `json:"subscriber,omitempty"`
	Flag               string                   `json:"flag,omitempty"`
	CreatedAt          string                   `json:"created_at,omitempty"`
	DeliveredAt        string                   `json:"delivered_at,omitempty"`
	TTLSeconds         int                      `json:"ttl_seconds,omitempty"`
	// Hops is the remaining hop budget for blind-gossip propagation
	// of DM traffic. Read on send_message (an origin MAY stamp a
	// budget; absent means the node assigns the default). NOT read on
	// relay_message: the relay chain's budget lives exclusively in
	// HopCount/MaxHops, and deliverRelayedMessage deliberately
	// IGNORES a top-level `hops` there — honouring it would let a
	// peer re-arm gossip propagation on a chain that is already at
	// hop_count≈max_hops. Semantics mirror BLE-mesh hop TTLs: a relay
	// forwards with Hops-1 and never re-gossips a message whose
	// remaining budget would drop below 1. omitempty keeps the field
	// absent both for legacy senders and for non-message frames; a
	// missing/zero value at the receiver means "legacy peer or
	// originator did not stamp a budget" and the receiver assigns
	// defaultMessageHopBudget AS IF IT ORIGINATED the message — the
	// value 0 is therefore never emitted on the wire.
	Hops       int    `json:"hops,omitempty"`
	Body       string `json:"body,omitempty"`
	Ciphertext string `json:"ciphertext,omitempty"`
	ExpiresAt  int64  `json:"expires_at,omitempty"`
	Count      int    `json:"count,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	// Query is the fragment an in-process caller is searching for. It has no
	// network command behind it — search_identities lives only in the local
	// frame table, because answering "which of your identities look like
	// this" for a remote caller is an enumeration oracle over everybody this
	// node has ever met.
	Query string `json:"query,omitempty"`
	// Exclude names the addresses a search_identities caller will not show
	// whatever the answer says: its own identity, and the identities it
	// already lists. They travel WITH the query so the node applies them
	// before its limit — a limit applied first turns a page of addresses
	// the caller was always going to discard into "nothing found", however
	// large the limit is. The frame never leaves the process, so this
	// costs a slice header rather than a serialisation.
	Exclude         []string `json:"exclude,omitempty"`
	Status          string   `json:"status,omitempty"`
	AckType         string   `json:"ack_type,omitempty"`
	ObservedAddress string   `json:"observed_address,omitempty"`
	Challenge       string   `json:"challenge,omitempty"`
	Signature       string   `json:"signature,omitempty"`
	Code            string   `json:"code,omitempty"`
	Error           string   `json:"error,omitempty"`
	// Details carries machine-readable payload for connection_notice-style
	// control frames. Shape is a function of Code. Kept as json.RawMessage
	// so the wire layer stays agnostic to per-code schemas — decode it in
	// the handler that understands the Code. omitempty prevents historical
	// frames (hello, welcome, auth_*) from serialising "details": null.
	Details         json.RawMessage       `json:"details,omitempty"`
	DMHeaders       []DMHeaderFrame       `json:"dm_headers,omitempty"`
	ChatEntries     []ChatEntryFrame      `json:"chat_entries,omitempty"`
	ChatPreviews    []ChatPreviewFrame    `json:"chat_previews,omitempty"`
	Conversations   []ConversationFrame   `json:"conversations,omitempty"`
	NetworkStats    *NetworkStatsFrame    `json:"network_stats,omitempty"`
	AggregateStatus *AggregateStatusFrame `json:"aggregate_status,omitempty"`
	ResourceUsage   *ResourceUsageFrame   `json:"resource_usage,omitempty"`
	TrafficHistory  *TrafficHistoryFrame  `json:"traffic_history,omitempty"`
	Capabilities    []string              `json:"capabilities,omitempty"`

	// DTypes is the datagram type set the peer declares on hello/welcome
	// (docs/protocol/datagram.md §6.1). The wire contract is
	// closed and is enforced on the receive side by
	// domain.ParseDeclaredDTypesField: the field IS the set, so a non-empty
	// array means exactly the names it carries, an explicitly EMPTY array
	// means the node speaks the envelope and has a handler for no type, and
	// an ABSENT field names nothing at all — the peer is an endpoint for no
	// type, and nothing is implied on its behalf. Order is insignificant,
	// duplicates collapse, and a bounds breach (more than 64 names, or a name
	// outside `[a-z0-9_]{1,64}`) drops the whole field back to the absent
	// form WITHOUT tearing the handshake down. The set is fixed for the
	// lifetime of the session — changing it means a new build, hence a
	// restart, hence new sessions.
	//
	// It is a POINTER to the slice so the two STATEMENTS stay distinguishable
	// on the wire: a plain []string with omitempty cannot put `"dtypes": []`
	// there, so "I speak the envelope and handle nothing" and "I said
	// nothing" would be the same bytes. Both currently lead a reader to the
	// same routing decision, and they are still kept apart because they are
	// different facts and the diagnostics report them as such. It costs
	// nothing on the receive side: a peer that predates the field ignores it,
	// and a peer that predates the amendment reads `[]` the way it always
	// read an empty list.
	//
	// omitempty is what makes the absent form expressible: only a node that
	// does not speak the envelope emits no field, and its handshake stays
	// wire-identical to the legacy one.
	DTypes *[]string `json:"dtypes,omitempty"`

	// ResolutionID / Resolution / ResolutionReason carry the
	// resolve_identity RPC pair (docs/protocol/identity-lookup.md §4.9):
	// the request names an operation by id, the reply carries the full
	// axis state; ResolutionReason selects the durable intent class
	// ("recovery" with Frame.ID as the reason id; default is the UI-chat
	// reason). Local RPC surface only — never dispatched on the P2P wire.
	ResolutionID     string                   `json:"resolution_id,omitempty"`
	ResolutionReason string                   `json:"resolution_reason,omitempty"`
	Resolution       *IdentityResolutionFrame `json:"resolution,omitempty"`

	// BackupName / IdentityBackup carry the identity_backup /
	// identity_restore local RPC pair (docs/protocol/identity-lookup.md
	// §5): the request names a backup INSIDE the node's own backup
	// directory, the reply reports what was written — neither key material
	// nor a filesystem path crosses the RPC boundary. A name, not a path:
	// a caller-supplied path would let an RPC client write a file anywhere
	// the node process can write, and read anything it can read. Local RPC
	// surface only — never dispatched on the P2P wire.
	BackupName      string               `json:"backup_name,omitempty"`
	PriorRecordName string               `json:"prior_record_name,omitempty"` // optional local restore evidence
	IdentityBackup  *IdentityBackupFrame `json:"identity_backup,omitempty"`

	// Relay fields (Iteration 1 — hop-by-hop relay)
	HopCount    int    `json:"hop_count,omitempty"`
	MaxHops     int    `json:"max_hops,omitempty"`
	PreviousHop string `json:"previous_hop,omitempty"`

	// Routing table fields (Iteration 1 — distance vector)
	// Used with type="announce_routes".
	AnnounceRoutes []AnnounceRouteFrame `json:"routes,omitempty"`

	// RawLine carries a pre-serialized JSON line (including trailing newline)
	// that bypasses MarshalFrameLine's json.Marshal. Used for frame types like
	// file_command that have their own wire format (FileCommandFrame) and must
	// be forwarded verbatim through the per-connection write queue.
	RawLine string `json:"-"`
}

type ContactFrame struct {
	Address string `json:"address"`
	PubKey  string `json:"pubkey"`
	BoxKey  string `json:"boxkey"`
	BoxSig  string `json:"boxsig"`
	// LastOnlineAt is what the node itself observed. Local RPC surface only —
	// never sent in P2P contact exchange. What local chat history says about a
	// contact is NOT carried here: it is recomputed by the application layer
	// at startup rather than persisted, so there is no second copy to keep in
	// step with this one.
	LastOnlineAt string `json:"last_online_at,omitempty"`
}

type MessageFrame struct {
	ID         string `json:"id"`
	Sender     string `json:"sender"`
	Recipient  string `json:"recipient"`
	Flag       string `json:"flag"`
	CreatedAt  string `json:"created_at"`
	TTLSeconds int    `json:"ttl_seconds"`
	// Hops carries the remaining mesh-propagation budget — see
	// Frame.Hops for the full contract (absent/0 = legacy peer,
	// receiver assigns the default budget as if it originated the
	// message; never emitted as 0). ONLY the mesh fan-out builder
	// (gossipPushFrame → push_message) stamps it. Final-delivery
	// surfaces — fetch_messages / fetch_inbox responses and
	// subscriber push, built by messageFrame — deliberately OMIT it:
	// the receiver there is the endpoint, and clients of the
	// local/query API expect the field absent. Do not "fix" that
	// asymmetry — it is the API contract.
	Hops int    `json:"hops,omitempty"`
	Body string `json:"body"`
}

type ReceiptFrame struct {
	SignerPublicKey string `json:"pubkey,omitempty"`
	Signature       string `json:"signature,omitempty"`
	MessageID       string `json:"message_id"`
	Sender          string `json:"sender"`
	Recipient       string `json:"recipient"`
	Status          string `json:"status"`
	DeliveredAt     string `json:"delivered_at"`
	// ObservedAt is the receiving node's own admission time, and it is
	// written by ONE builder — the local fetch_delivery_receipts reply —
	// so that a client reading the backlog sees the same time the live
	// receipt event gave it. The relay and gossip builders leave it empty:
	// forwarding a receipt means forwarding the author's claim, and our
	// note about when we happened to see it is not part of that claim.
	ObservedAt string `json:"observed_at,omitempty"`
}

type NoticeFrame struct {
	ID         string `json:"id"`
	ExpiresAt  int64  `json:"expires_at"`
	Ciphertext string `json:"ciphertext"`
}

type PeerHealthFrame struct {
	Address             string   `json:"address"`
	PeerID              string   `json:"peer_id,omitempty"`
	ConnID              uint64   `json:"conn_id,omitempty"`
	Network             string   `json:"network,omitempty"`
	Direction           string   `json:"direction,omitempty"`
	ClientVersion       string   `json:"client_version,omitempty"`
	ClientBuild         int      `json:"client_build,omitempty"`
	ProtocolVersion     int      `json:"protocol_version,omitempty"`
	State               string   `json:"state"`
	Connected           bool     `json:"connected"`
	PendingCount        int      `json:"pending_count,omitempty"`
	LastConnectedAt     string   `json:"last_connected_at,omitempty"`
	LastDisconnectedAt  string   `json:"last_disconnected_at,omitempty"`
	LastPingAt          string   `json:"last_ping_at,omitempty"`
	LastPongAt          string   `json:"last_pong_at,omitempty"`
	LastUsefulSendAt    string   `json:"last_useful_send_at,omitempty"`
	LastUsefulReceiveAt string   `json:"last_useful_receive_at,omitempty"`
	ConsecutiveFailures int      `json:"consecutive_failures,omitempty"`
	LastError           string   `json:"last_error,omitempty"`
	Score               int      `json:"score"`
	BannedUntil         string   `json:"banned_until,omitempty"`
	BytesSent           int64    `json:"bytes_sent"`
	BytesReceived       int64    `json:"bytes_received"`
	TotalTraffic        int64    `json:"total_traffic"`
	Capabilities        []string `json:"capabilities,omitempty"`
	DHTRelay            bool     `json:"dht_relay,omitempty"`
	SlotState           string   `json:"slot_state,omitempty"`             // CM slot lifecycle state (queued/dialing/active/reconnecting/retry_wait)
	SlotRetryCount      int      `json:"slot_retry_count,omitempty"`       // how many consecutive dial retries the slot has performed
	SlotGeneration      uint64   `json:"slot_generation,omitempty"`        // monotonic generation counter for stale-event suppression
	SlotConnectedAddr   string   `json:"slot_connected_address,omitempty"` // actual TCP address used for the active connection

	// Capture state — per-connection recording diagnostics (plan §8.1).
	Recording              bool   `json:"recording,omitempty"`
	RecordingFile          string `json:"recording_file,omitempty"`
	RecordingStartedAt     string `json:"recording_started_at,omitempty"`
	RecordingScope         string `json:"recording_scope,omitempty"`
	RecordingError         string `json:"recording_error,omitempty"`
	RecordingDroppedEvents int64  `json:"recording_dropped_events,omitempty"`

	// Machine-readable disconnect diagnostics.
	//
	// LastErrorCode: protocol.ErrorCode of the most recent pre-handshake
	// rejection (e.g. "incompatible-protocol-version"). Set by
	// penalizeOldProtocolPeer. Cleared on successful reconnect and by
	// operator add_peer override.
	//
	// LastDisconnectCode: protocol.ErrorCode that caused the most recent
	// post-handshake socket teardown (e.g. "frame-too-large",
	// "rate-limited"). Empty when the disconnect was clean, non-protocol,
	// or the error maps to the generic "protocol-error" sentinel. Cleared
	// on successful reconnect.
	LastErrorCode               string `json:"last_error_code,omitempty"`
	LastDisconnectCode          string `json:"last_disconnect_code,omitempty"`
	IncompatibleVersionAttempts int    `json:"incompatible_version_attempts,omitempty"`
	LastIncompatibleVersionAt   string `json:"last_incompatible_version_at,omitempty"`
	ObservedPeerVersion         int    `json:"observed_peer_version,omitempty"`
	ObservedPeerMinimumVersion  int    `json:"observed_peer_minimum_version,omitempty"`
	VersionLockoutActive        bool   `json:"version_lockout_active,omitempty"`
}

// NetworkStatsFrame provides aggregated traffic statistics for the entire node.
type NetworkStatsFrame struct {
	TotalBytesSent     int64              `json:"total_bytes_sent"`
	TotalBytesReceived int64              `json:"total_bytes_received"`
	TotalTraffic       int64              `json:"total_traffic"`
	ConnectedPeers     int                `json:"connected_peers"`
	KnownPeers         int                `json:"known_peers"`
	PeerTraffic        []PeerTrafficFrame `json:"peer_traffic"`
	// Transport is the monotonic transport byte count, filled only by the
	// local fetch_traffic_totals answer. It is a separate block rather than a
	// new meaning for the totals above: those are per-peer attribution summed
	// up, and they can dip when a session leaves the registry before its bytes
	// are folded into health, or when a health row is evicted. nil means the
	// answer was produced by a path that does not report it.
	Transport *TransportTrafficFrame `json:"transport,omitempty"`
	// KeyHygiene counts key material the node refused to use. Absent from
	// replies of builds that predate it; see docs/protocol/peers.md.
	KeyHygiene *KeyHygieneFrame `json:"key_hygiene,omitempty"`
}

// KeyHygieneFrame is the operator's view of signing/box keys the node refused
// and of the key sync that unknown non-DM authors trigger. Every one of these
// refusals is silent on the wire.
type KeyHygieneFrame struct {
	RefusedTrustedContacts int    `json:"refused_trusted_contacts"`
	DroppedTrustedBoxPairs int    `json:"dropped_trusted_box_pairs"`
	UnattributedNonDMDrops uint64 `json:"unattributed_non_dm_drops"`
	NonDMKeySyncPasses     uint64 `json:"non_dm_key_sync_passes"`
	NonDMKeySyncSkipped    uint64 `json:"non_dm_key_sync_skipped"`
	// RefusedLayeredEnvelopes counts authentic direct messages to this node
	// refused for good because of what their author signed under a layer
	// profile. Absent from replies of builds that predate it.
	RefusedLayeredEnvelopes uint64 `json:"refused_layered_envelopes"`
}

// TransportTrafficFrame carries every byte read from or written to a peer
// socket since StartedAt. The counters never decrease while StartedAt stays
// the same; a new StartedAt marks a process restart, after which they start
// from zero again. A rate is a difference of two readings with the same
// StartedAt over the difference of their ReadAt.
type TransportTrafficFrame struct {
	StartedAt     time.Time `json:"started_at"`
	ReadAt        time.Time `json:"read_at"`
	BytesSent     uint64    `json:"bytes_sent"`
	BytesReceived uint64    `json:"bytes_received"`
}

// PeerTrafficFrame holds per-peer traffic counters.
type PeerTrafficFrame struct {
	Address       string `json:"address"`
	BytesSent     int64  `json:"bytes_sent"`
	BytesReceived int64  `json:"bytes_received"`
	TotalTraffic  int64  `json:"total_traffic"`
	Connected     bool   `json:"connected"`
}

// AggregateStatusFrame is the wire representation of the node's aggregate
// network health returned by the fetch_aggregate_status local RPC command.
// Desktop consumes this frame instead of computing the status locally.
type AggregateStatusFrame struct {
	Status          string `json:"status"`          // offline | reconnecting | limited | warning | healthy
	UsablePeers     int    `json:"usable_peers"`    // healthy + degraded — can route messages
	ConnectedPeers  int    `json:"connected_peers"` // usable + stalled
	TotalPeers      int    `json:"total_peers"`     // connected + reconnecting
	PendingMessages int    `json:"pending_messages"`

	// Version policy snapshot — embedded directly in AggregateStatusFrame
	// (not a separate top-level block). All fields are omitempty for
	// backward compatibility with consumers that predate version detection.
	//
	// UpdateReason is a closed enum with exactly four values:
	//   ""                                        — no signal (update_available=false)
	//   "peer_build_newer"                        — build heuristic only
	//   "incompatible_version_reporters"          — version evidence or lockout
	//   "peer_build_and_incompatible_version"     — both active
	//
	// Precedence: both > incompatible_version > peer_build > none.
	UpdateAvailable              bool   `json:"update_available,omitempty"`
	UpdateReason                 string `json:"update_reason,omitempty"`
	IncompatibleVersionReporters int    `json:"incompatible_version_reporters,omitempty"`
	MaxObservedPeerBuild         int    `json:"max_observed_peer_build,omitempty"`
	// MaxObservedPeerVersion is the highest protocol version among incompatible
	// peers (runtime reporters + persisted lockouts). See domain.VersionPolicySnapshot.
	MaxObservedPeerVersion int `json:"max_observed_peer_version,omitempty"`

	// V2TLSFirst is always true on this build. Retained on the wire for clients.
	V2TLSFirst bool `json:"v2_tls_first"`
}

// ResourceUsageFrame is the wire representation of the node's process
// memory footprint, cgroup memory, connection count, and uptime,
// returned by the fetch_resource_usage local RPC command. Desktop
// consumes this frame (via the prober) the same way it consumes
// fetch_aggregate_status — through the local-frame dispatch, NOT a
// direct method call into the node. It carries the FULL field set
// (machine + human) so the embedded path is byte-for-byte equivalent to
// the public getResourceUsage RPC; the Info tab renders only the Memory
// / Uptime subset but the rest is available to any frame consumer. Field
// semantics mirror domain.ResourceUsage.
type ResourceUsageFrame struct {
	MemSysBytes       uint64 `json:"mem_sys_bytes"`
	MemSysHuman       string `json:"mem_sys_human"`
	MemHeapAllocBytes uint64 `json:"mem_heap_alloc_bytes"`
	MemHeapAllocHuman string `json:"mem_heap_alloc_human"`

	HeapInuseBytes    uint64 `json:"heap_inuse_bytes"`
	HeapInuseHuman    string `json:"heap_inuse_human"`
	HeapIdleBytes     uint64 `json:"heap_idle_bytes"`
	HeapIdleHuman     string `json:"heap_idle_human"`
	HeapReleasedBytes uint64 `json:"heap_released_bytes"`
	HeapReleasedHuman string `json:"heap_released_human"`
	GCSysBytes        uint64 `json:"gc_sys_bytes"`
	GCSysHuman        string `json:"gc_sys_human"`

	CgroupMemLimitBytes uint64 `json:"cgroup_mem_limit_bytes"`
	CgroupMemLimitHuman string `json:"cgroup_mem_limit_human"`
	CgroupMemUsageBytes uint64 `json:"cgroup_mem_usage_bytes"`
	CgroupMemUsageHuman string `json:"cgroup_mem_usage_human"`

	ConnectionCount int `json:"connection_count"`

	UptimeSeconds int64  `json:"uptime_seconds"`
	UptimeHuman   string `json:"uptime_human"`
	SampledAt     string `json:"sampled_at"` // RFC3339Nano UTC
}

// TrafficHistoryFrame holds a rolling window of per-second traffic samples.
// IdentityResolutionFrame is the RPC projection of one identity lookup's
// §4.9 state: the four axes plus the progress flags.
type IdentityResolutionFrame struct {
	ResolutionID       string `json:"resolution_id"`
	Target             string `json:"target"`
	Lifecycle          string `json:"lifecycle"`
	Authority          string `json:"authority"`
	DMAvailable        string `json:"dm_available"`
	Usable             bool   `json:"usable"`
	InteractiveTimeout bool   `json:"interactive_timeout,omitempty"`
	NoRoute            bool   `json:"no_route,omitempty"`
	// AnswerAttemptGen (zero unless terminal-succeeded) is the resolver's
	// monotonic generation of the attempt whose proven answer terminated
	// the resolution; AttemptGenWatermark is the counter's value at reply
	// time. Together they are the recovery gate's question-freshness
	// anchor: an answer proves a question asked after the arm exactly
	// when its generation exceeds the watermark recorded at arm time.
	AnswerAttemptGen    uint64 `json:"answer_attempt_gen,omitempty"`
	AttemptGenWatermark uint64 `json:"attempt_gen_watermark,omitempty"`
}

// IdentityBackupFrame is the local-RPC result of identity_backup /
// identity_restore (docs/protocol/identity-lookup.md §5): the backup NAME
// involved, the identity it carries and the caveats the caller is obliged
// to surface — never the key material itself, and never an absolute path.
// The node's filesystem layout is information the caller does not need and
// an attacker with RPC access would happily take.
type IdentityBackupFrame struct {
	Name      string `json:"name"`
	Address   string `json:"address"`
	RecordSeq uint64 `json:"record_seq,omitempty"`
	// BoxKeyDerived marks the legacy Ed25519-only import branch: the
	// address is preserved, the encryption key is derived and may differ
	// from the original — Warning spells that out for the user.
	BoxKeyDerived   bool   `json:"box_key_derived,omitempty"`
	RestartRequired bool   `json:"restart_required,omitempty"`
	Warning         string `json:"warning,omitempty"`
}

type TrafficHistoryFrame struct {
	IntervalSeconds int                  `json:"interval_seconds"`
	Capacity        int                  `json:"capacity"`
	Count           int                  `json:"count"`
	Samples         []TrafficSampleFrame `json:"samples"`
}

// TrafficSampleFrame is a single data point in the traffic history.
type TrafficSampleFrame struct {
	Timestamp     string `json:"timestamp"`
	BytesSentPS   int64  `json:"bytes_sent_ps"`
	BytesRecvPS   int64  `json:"bytes_recv_ps"`
	TotalSent     int64  `json:"total_sent"`
	TotalReceived int64  `json:"total_received"`
}

type PendingMessageFrame struct {
	ID            string `json:"id"`
	Recipient     string `json:"recipient,omitempty"`
	Status        string `json:"status"`
	QueuedAt      string `json:"queued_at,omitempty"`
	LastAttemptAt string `json:"last_attempt_at,omitempty"`
	Retries       int    `json:"retries,omitempty"`
	Error         string `json:"error,omitempty"`
}

// Connection-notice wire constants.
//
// type="connection_notice" is a universal transport/control frame that
// carries a machine-readable Code plus Details describing why the
// connection is about to be closed or why a handshake decision is being
// forwarded to the caller. Unlike type="error", connection_notice is
// not tied to a specific request/reply interaction and explicitly
// includes Status so callers know the expected transport action.
const (
	// FrameTypeConnectionNotice is the canonical type string for the
	// universal transport/control frame introduced by the advertise-address
	// convergence contract. Currently the only producer is the peer-banned
	// notice path — the v10/v11 observed-address-mismatch consumer was
	// removed in the v12 cleanup phase.
	FrameTypeConnectionNotice = "connection_notice"

	// ConnectionStatusClosing is the only Status value currently shipped
	// with connection_notice: the responder will close the TCP socket
	// immediately after the frame is flushed.
	ConnectionStatusClosing = "closing"
)

// CodeAddPeerNotDialledConnectOnly is the Code of an "ok" add_peer reply
// whose peer was registered but not dialled, because a connect_only pin to
// another peer is live: under a pin the node dials only the pinned address.
// The peer is dialled only if add_peer is issued again after the pin is
// cleared — clearing the pin alone does not dial a peer the candidate filters
// would skip, such as a private LAN address. Status names the pin.
const CodeAddPeerNotDialledConnectOnly = "add-peer-not-dialled-connect-only"

// PeerBannedReason is the closed enum of machine-readable reasons the
// responder can cite when sending a peer-banned notice. Kept as a
// distinct string type so stray untyped assignments are a compile error.
// The wire form is a plain JSON string; unknown values decode as-is and
// callers must treat them as opaque — the dialler only needs Until to
// honour the ban, the reason is advisory.
type PeerBannedReason string

const (
	// PeerBannedReasonBlacklisted is the IP-wide blacklist hit, the sole
	// producer today. Emission sits on the addBanScore zero→non-zero
	// transition and rides out on the still-open ConnID so the dialler
	// learns the ban window before teardown.
	PeerBannedReasonBlacklisted PeerBannedReason = "blacklisted"
	// PeerBannedReasonPeerBan is a per-peer refusal the dialler records
	// against the address it dialled, never against the IP. Emitted on an
	// incompatible hello, and without Until on a v1 hello (or auth_session)
	// naming an identity that proved itself over v2. The responder charges
	// nothing for the latter — the claim is unproven — but the dialler does
	// suppress the address for its default window (24 h on v28–v30 builds),
	// and an upgrade of the dialler does not lift it before the window ends.
	// Until is left out because a short window read against the dialler's
	// clock is fragile when the two clocks disagree.
	PeerBannedReasonPeerBan PeerBannedReason = "peer-ban"
	// PeerBannedReasonSelfIdentity is emitted when the responder detects
	// that the inbound hello carries the responder's own Ed25519
	// identity — i.e. the sender is actually the local node reflected
	// back via NAT loopback, a peer-exchange mirror, a fallback-port
	// alias, or an onion-to-clearnet echo. The dialler should treat this
	// as an address-level dead-end and stop redialling the endpoint so
	// the node does not spin in a self-loop.
	PeerBannedReasonSelfIdentity PeerBannedReason = "self-identity"
)

// PeerBannedDetails is the schema for Frame.Details when
// Code == ErrCodePeerBanned. Until is the wall-clock time the ban lifts,
// encoded as UTC RFC3339 so the dialler can parse without ambiguity.
// Reason selects the dialler's persistence SCOPE: `peer-ban` /
// `self-identity` suppress only this PeerAddress, while `blacklisted`
// additionally counts toward an IP-wide escalation that, past a
// distinct-offender threshold, suppresses every sibling behind the
// egress (see node.handlePeerBannedNotice and docs/protocol/errors.md).
// A dialler MUST still honour the ban regardless of reason — the reason
// only widens or narrows the blast radius, it never makes the notice a
// no-op. Fields are omitempty so a minimal notice ({code:"peer-banned"})
// is valid — a dialler that receives no Until falls back to a
// conservative local default. A
// dialler-supplied remote Until is trusted verbatim: if the responder
// declares a ten-year ban, the dialler records ten years. The peer has
// authority over its own refusal window, and argument with that decision
// on the dialler side only wastes connect attempts.
type PeerBannedDetails struct {
	Until  string           `json:"until,omitempty"`
	Reason PeerBannedReason `json:"reason,omitempty"`
}

// MarshalPeerBannedDetails serialises the ban-notice payload into the
// opaque json.RawMessage carried by Frame.Details. Until is written as
// UTC RFC3339. Passing a zero time emits no "until" key, which the
// dialler will treat as "ban with unknown expiration" and apply its
// local default. Returns (nil, nil) when both fields are empty so the
// Details field is omitted entirely by omitempty.
func MarshalPeerBannedDetails(until time.Time, reason PeerBannedReason) (json.RawMessage, error) {
	details := PeerBannedDetails{Reason: reason}
	if !until.IsZero() {
		details.Until = until.UTC().Format(time.RFC3339)
	}
	if details.Until == "" && details.Reason == "" {
		return nil, nil
	}
	payload, err := json.Marshal(details)
	if err != nil {
		return nil, err
	}
	return payload, nil
}

// ParsePeerBannedDetails decodes Frame.Details for a connection_notice
// with Code == ErrCodePeerBanned. Returns the decoded struct and, when
// Until was present, the parsed time. A zero time.Time return means the
// notice did not carry an expiration and the caller must fall back to a
// local default. Empty raw input is not an error: the minimal notice
// shape is legal.
func ParsePeerBannedDetails(raw json.RawMessage) (PeerBannedDetails, time.Time, error) {
	if len(raw) == 0 {
		return PeerBannedDetails{}, time.Time{}, nil
	}
	var details PeerBannedDetails
	if err := json.Unmarshal(raw, &details); err != nil {
		return PeerBannedDetails{}, time.Time{}, err
	}
	if details.Until == "" {
		return details, time.Time{}, nil
	}
	parsed, err := time.Parse(time.RFC3339, details.Until)
	if err != nil {
		return details, time.Time{}, fmt.Errorf("peer-banned details: invalid until: %w", err)
	}
	return details, parsed.UTC(), nil
}

func IsJSONLine(line string) bool {
	line = strings.TrimSpace(line)
	return strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}")
}

// maxJSONDepth is the maximum nesting depth allowed in inbound JSON frames.
// The Frame struct has a maximum depth of 3 (top-level → array element →
// nested struct). Anything deeper is either malformed or a deliberate attempt
// to amplify memory allocation in the JSON tokenizer.
const maxJSONDepth = 10

// frameLineBufPool recycles the scratch []byte that backs json.Unmarshal's
// input. Previously ParseFrameLine allocated a fresh []byte(line) copy on every
// inbound frame — on the route-announce churn path (one ParseFrameLine per
// frame line, scaling with route flap volume) that single copy was the largest
// line item in the alloc_space profile. encoding/json never retains a reference
// to its input buffer: every string field is freshly allocated and every
// json.RawMessage field (including AnnounceRouteFrame.Extra) is copied out via
// append, so the scratch buffer is safe to reuse the instant Unmarshal returns.
var frameLineBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1024)
		return &b
	},
}

// maxPooledFrameLineCap bounds the capacity we are willing to retain in the
// pool. Command-plane frames are <128 KiB; response-plane lines can legally
// reach MaxResponseLine (8 MiB). Returning an 8 MiB buffer to the pool would
// pin that memory indefinitely, so oversized scratch buffers are dropped on the
// floor (GC reclaims them) instead of being recycled.
const maxPooledFrameLineCap = 128 * 1024

func ParseFrameLine(line string) (Frame, error) {
	if err := checkJSONDepth(line, maxJSONDepth); err != nil {
		return Frame{}, err
	}
	bufp := frameLineBufPool.Get().(*[]byte)
	buf := append((*bufp)[:0], line...)
	var frame Frame
	err := json.Unmarshal(buf, &frame)
	if cap(buf) <= maxPooledFrameLineCap {
		*bufp = buf
		frameLineBufPool.Put(bufp)
	}
	return frame, err
}

// checkJSONDepth scans the raw JSON string for nesting depth (counting { and
// [ as depth increments). Returns an error if the depth exceeds maxDepth.
// This runs in O(n) time with zero allocations — much cheaper than letting
// json.Decoder parse a deeply nested structure.
func checkJSONDepth(data string, maxDepth int) error {
	depth := 0
	inString := false
	escaped := false
	for i := 0; i < len(data); i++ {
		c := data[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && inString {
			escaped = true
			continue
		}
		if c == '"' {
			inString = !inString
			continue
		}
		if inString {
			continue
		}
		switch c {
		case '{', '[':
			depth++
			if depth > maxDepth {
				return fmt.Errorf("JSON nesting depth %d exceeds maximum %d", depth, maxDepth)
			}
		case '}', ']':
			depth--
		}
	}
	return nil
}

// MaxFrameLine is the writer-side wire size budget for a single
// serialized frame line on the COMMAND plane (inbound TCP via
// handleConn / writeFrameToInboundConn). The value is kept in lock-step
// with the receive-side maxCommandLineBytes guard inside admission.go:
// any frame larger than MaxFrameLine will be rejected by the remote
// command-plane reader with errCode=frame-too-large, so the sender MUST
// refuse to put oversize frames on the wire instead of burning a
// connection per offending frame. The budget includes the trailing
// newline byte — see MarshalFrameLineWithLimit for the off-by-one
// rationale. The constant is exported so tests in adjacent packages
// can pin its value without re-deriving the budget.
const MaxFrameLine = 128 * 1024

// MaxResponseLine is the writer-side wire size budget for a single
// serialized frame line on the RESPONSE plane (peer-session writes via
// peerSessionRequest, where the receiver dispatches through the
// readPeerSession line reader bound by maxResponseLineBytes). Response
// frames legally batch many DM bodies into a single line (contacts,
// messages, inbox), so the budget is wider than MaxFrameLine. As with
// MaxFrameLine, the budget includes the trailing newline byte — see
// MarshalFrameLineWithLimit for the off-by-one rationale.
const MaxResponseLine = 8 * 1024 * 1024

// MarshalFrameLine serializes a frame to its wire form without any
// size guard. Callers that need the writer-side wire-size budget — and
// most production callers do — MUST use MarshalFrameLineWithLimit
// instead, picking MaxFrameLine for command-plane writes and
// MaxResponseLine for peer-session writes. This unguarded entry point
// stays in the API for tests, raw-line fast-path callers, and shared
// infrastructure (NetCore.Send / SendSync) where the direction of the
// frame is unknown to the marshaller.
//
// The RawLine fast-path is left untrusted on purpose — its caller
// already owns the wire shape and chose to bypass json.Marshal.
func MarshalFrameLine(frame Frame) (string, error) {
	if frame.RawLine != "" {
		return frame.RawLine, nil
	}
	buf, err := encodeFrameLineToPooledBuf(frame)
	if err != nil {
		return "", err
	}
	line := buf.String()
	putFrameEncodeBuf(buf)
	return line, nil
}

// MarshalFrameLineBytes is MarshalFrameLine returning a single caller-owned
// []byte (the newline-terminated wire line) instead of a string. The hot
// network senders (sendFrameViaNetwork / sendHandshakeReplyViaNetwork) hand
// the wire line to the async Network.SendFrame as []byte, so MarshalFrameLine
// forced them to allocate twice — once for buf.String() and again for
// []byte(line). This path copies the encoded buffer out exactly once.
//
// For a RawLine frame the single []byte(RawLine) copy matches what the old
// MarshalFrameLine + []byte(line) pair did (the string return was zero-copy
// but the caller's []byte conversion was not), so the compact-frame senders
// see no regression while the JSON-encoded senders drop a whole copy. The
// wire bytes are identical to MarshalFrameLine's string, byte for byte.
func MarshalFrameLineBytes(frame Frame) ([]byte, error) {
	if frame.RawLine != "" {
		return []byte(frame.RawLine), nil
	}
	buf, err := encodeFrameLineToPooledBuf(frame)
	if err != nil {
		return nil, err
	}
	out := append([]byte(nil), buf.Bytes()...)
	putFrameEncodeBuf(buf)
	return out, nil
}

// frameEncodeBufPool reuses the scratch bytes.Buffer that MarshalFrameLine[WithLimit]
// encode into (the write path — distinct from frameLineBufPool, which recycles
// the []byte scratch of the ParseFrameLine read path). Every outbound frame is
// serialised on the hot writer path; a fresh json.Marshal []byte plus the old
// `string(data)+"\n"` concat allocated the payload three times per send (the
// dominant bytes.growSlice churn in the heap profile). The pooled buffer reuses
// its backing array across calls and json.Encoder appends the newline, leaving a
// single copy — buf.String() — for the returned wire line. The retain cap reuses
// maxPooledFrameLineCap for the same "don't pin an 8 MiB response buffer" reason.
var frameEncodeBufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// encodeFrameLineToPooledBuf writes frame as a compact-JSON wire line
// (terminated by '\n', exactly as json.Marshal(frame)+"\n" — encoding/json
// HTML-escapes in both paths, so the wire bytes are unchanged) into a pooled
// buffer the caller MUST hand back via putFrameEncodeBuf after copying out.
func encodeFrameLineToPooledBuf(frame Frame) (*bytes.Buffer, error) {
	buf := frameEncodeBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	if err := json.NewEncoder(buf).Encode(frame); err != nil {
		putFrameEncodeBuf(buf)
		return nil, err
	}
	return buf, nil
}

// putFrameEncodeBuf returns a scratch buffer to the encode pool unless it grew
// past maxPooledFrameLineCap, in which case it is dropped so a one-off large
// frame cannot pin memory in the pool.
func putFrameEncodeBuf(buf *bytes.Buffer) {
	if buf.Cap() > maxPooledFrameLineCap {
		return
	}
	frameEncodeBufPool.Put(buf)
}

// MarshalFrameLineWithLimit serializes a frame to its wire form,
// rejecting frames whose final wire line (JSON + trailing newline)
// exceeds maxBytes with ErrFrameTooLarge. Use MaxFrameLine (128 KiB)
// for command-plane writes (inbound TCP via writeFrameToInboundConn)
// and MaxResponseLine (8 MiB) for peer-session writes that legally
// carry batched responses (contacts, messages, inbox).
//
// The size budget is computed against the FULL wire line including
// the trailing newline so it matches the receive-side bufio.Reader
// line counter byte-for-byte: a JSON payload that would emit a wire
// line of exactly maxBytes+1 (JSON length == maxBytes, plus '\n')
// would be rejected by the remote, so the writer-side guard rejects
// it here too.
//
// The RawLine fast-path is also size-checked because callers using
// RawLine still produce bytes that hit the same wire limits — only
// the fast-path skips the JSON marshal step, not the size budget.
func MarshalFrameLineWithLimit(frame Frame, maxBytes int) (string, error) {
	if frame.RawLine != "" {
		if len(frame.RawLine) > maxBytes {
			return "", fmt.Errorf("MarshalFrameLineWithLimit: raw line size %d exceeds %d: %w", len(frame.RawLine), maxBytes, ErrFrameTooLarge)
		}
		return frame.RawLine, nil
	}
	buf, err := encodeFrameLineToPooledBuf(frame)
	if err != nil {
		return "", err
	}
	// buf already holds the full wire line (compact JSON + trailing '\n'), so
	// buf.Len() is the exact byte count the receive-side line reader counts —
	// the same len(data)+1 the previous json.Marshal path checked. Reject
	// before copying the line out of the pooled buffer.
	if buf.Len() > maxBytes {
		jsonLen := buf.Len() - 1
		putFrameEncodeBuf(buf)
		return "", fmt.Errorf("MarshalFrameLineWithLimit: frame size %d (with newline %d) exceeds %d: %w", jsonLen, jsonLen+1, maxBytes, ErrFrameTooLarge)
	}
	line := buf.String()
	putFrameEncodeBuf(buf)
	return line, nil
}

type ChatEntryFrame struct {
	ID             string `json:"id"`
	Sender         string `json:"sender"`
	Recipient      string `json:"recipient"`
	Body           string `json:"body"`
	CreatedAt      string `json:"created_at"`
	Flag           string `json:"flag,omitempty"`
	DeliveryStatus string `json:"delivery_status,omitempty"`
	TTLSeconds     int    `json:"ttl_seconds,omitempty"`
	Metadata       string `json:"metadata,omitempty"`
}

type DMHeaderFrame struct {
	ID        string `json:"id"`
	Sender    string `json:"sender"`
	Recipient string `json:"recipient"`
	CreatedAt string `json:"created_at"`
}

type ChatPreviewFrame struct {
	PeerAddress    string `json:"peer_address"`
	ID             string `json:"id"`
	Sender         string `json:"sender"`
	Recipient      string `json:"recipient"`
	Body           string `json:"body"`
	CreatedAt      string `json:"created_at"`
	Flag           string `json:"flag,omitempty"`
	DeliveryStatus string `json:"delivery_status,omitempty"`
	TTLSeconds     int    `json:"ttl_seconds,omitempty"`
	Metadata       string `json:"metadata,omitempty"`
}

// AnnounceRouteFrame is a single route entry inside an announce_routes frame.
// The wire format carries only the fields needed for distance-vector convergence;
// RemainingTTL and Source are derived locally by the receiver.
//
// Extra preserves any JSON fields beyond the known set (identity, origin,
// hops, seq). When a node re-announces a route learned from a neighbor,
// the Extra blob is forwarded unchanged — ensuring that future protocol
// extensions (e.g. onion box keys) survive transit through older nodes
// that do not yet understand them.
type AnnounceRouteFrame struct {
	Identity string `json:"identity"`
	Origin   string `json:"origin"`
	Hops     int    `json:"hops"`
	SeqNo    uint64 `json:"seq"`

	// Extra holds unknown JSON fields for forward-compatible relay.
	// Nil when no extra fields are present.
	Extra json.RawMessage `json:"-"`
}

// knownRouteFields lists JSON keys that AnnounceRouteFrame handles itself.
// Everything else is captured into Extra for forward-compatible relay.
var knownRouteFields = map[string]struct{}{
	"identity": {},
	"origin":   {},
	"hops":     {},
	"seq":      {},
}

// UnmarshalJSON deserializes an AnnounceRouteFrame, capturing any fields
// beyond the known set into Extra for forward-compatible relay.
func (f *AnnounceRouteFrame) UnmarshalJSON(data []byte) error {
	// Decode the known fields via an alias to avoid infinite recursion.
	type plain AnnounceRouteFrame
	if err := json.Unmarshal(data, (*plain)(f)); err != nil {
		return err
	}

	// Reset Extra before collecting unknown keys. Without this, a reused
	// struct instance would keep stale Extra from a previous Unmarshal call
	// when the new payload has no unknown fields.
	f.Extra = nil

	// Collect all top-level keys and keep the unknown ones.
	var allFields map[string]json.RawMessage
	if err := json.Unmarshal(data, &allFields); err != nil {
		return err
	}

	extra := make(map[string]json.RawMessage, len(allFields))
	for k, v := range allFields {
		if _, known := knownRouteFields[k]; !known {
			extra[k] = v
		}
	}

	if len(extra) > 0 {
		raw, err := json.Marshal(extra)
		if err != nil {
			return err
		}
		f.Extra = raw
	}

	return nil
}

// MarshalJSON serializes an AnnounceRouteFrame, merging any Extra fields
// back into the top-level JSON object alongside the known fields.
func (f AnnounceRouteFrame) MarshalJSON() ([]byte, error) {
	// Start with Extra if present, then overlay known fields on top.
	// Known fields always win if there's a key collision.
	var obj map[string]json.RawMessage
	if len(f.Extra) > 0 {
		if err := json.Unmarshal(f.Extra, &obj); err != nil {
			return nil, fmt.Errorf("AnnounceRouteFrame: malformed Extra: %w", err)
		}
		if obj == nil {
			// Extra was valid JSON but not an object (e.g. "null").
			// Only JSON objects can carry extension fields.
			return nil, fmt.Errorf("AnnounceRouteFrame: Extra is not a JSON object")
		}
	} else {
		obj = make(map[string]json.RawMessage, 4)
	}

	if raw, err := json.Marshal(f.Identity); err == nil {
		obj["identity"] = raw
	}
	if raw, err := json.Marshal(f.Origin); err == nil {
		obj["origin"] = raw
	}
	if raw, err := json.Marshal(f.Hops); err == nil {
		obj["hops"] = raw
	}
	if raw, err := json.Marshal(f.SeqNo); err == nil {
		obj["seq"] = raw
	}

	return json.Marshal(obj)
}

type ConversationFrame struct {
	PeerAddress string `json:"peer_address"`
	LastMessage string `json:"last_message,omitempty"`
	Count       int    `json:"count"`
	UnreadCount int    `json:"unread_count"`
}
