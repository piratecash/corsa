package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service"
)

// CommandRequest holds the parsed input for a command execution.
type CommandRequest struct {
	Name string
	Args map[string]interface{}

	// Ctx carries cancellation for long-running commands. Handlers that
	// perform I/O should check Ctx.Done() and return early when the
	// caller abandons the request. Nil means no cancellation — handlers
	// must treat a nil Ctx the same as context.Background().
	Ctx context.Context
}

// ErrorKind categorizes command errors so the HTTP layer can map them
// to correct status codes without inspecting error messages.
type ErrorKind int

const (
	// ErrValidation means the caller sent bad input (missing/invalid args).
	ErrValidation ErrorKind = iota

	// ErrInternal means the command failed due to a provider or system error.
	ErrInternal

	// ErrNotFound means the requested command does not exist in the table.
	ErrNotFound

	// ErrUnavailable means the command exists but is not available in this
	// operating mode (e.g. chatlog commands on a standalone node).
	ErrUnavailable

	// ErrForbidden means the command exists and works, but not from where
	// the caller reached it (see TransportPolicy). Distinct from
	// ErrUnavailable on purpose: 503 invites a retry, and retrying from the
	// same host will never help.
	ErrForbidden
)

// HTTPStatus returns the HTTP status code corresponding to this error kind.
// Uses net/http constants — CommandTable is transport-agnostic, no Fiber dependency.
func (k ErrorKind) HTTPStatus() int {
	switch k {
	case ErrValidation:
		return http.StatusBadRequest
	case ErrNotFound:
		return http.StatusNotFound
	case ErrUnavailable:
		return http.StatusServiceUnavailable
	case ErrForbidden:
		return http.StatusForbidden
	case ErrInternal:
		return http.StatusInternalServerError
	default:
		return http.StatusInternalServerError
	}
}

// CommandResponse holds the result of a command execution.
type CommandResponse struct {
	// Data contains the response payload.
	// For frame-based commands this is a serialized protocol.Frame.
	// For raw JSON commands (chatlog) this is the raw JSON string.
	Data json.RawMessage

	// Error is set when the command fails.
	Error error

	// ErrorKind categorizes the error for HTTP status mapping.
	// Only meaningful when Error is non-nil.
	ErrorKind ErrorKind
}

// CommandHandler is a function that executes a single RPC command.
type CommandHandler func(req CommandRequest) CommandResponse

// CommandTable is the single source of truth for command registration and execution.
// Both the Fiber HTTP layer and the desktop UI console call into this table.
// No HTTP, no network — pure in-process function dispatch.
type CommandTable struct {
	mu          sync.RWMutex
	handlers    map[string]CommandHandler
	metadata    map[string]CommandInfo
	unavailable map[string]bool   // mode-gated commands registered as unavailable
	aliases     map[string]string // alias → canonical name (deprecated snake_case → camelCase)
}

// NewCommandTable creates an empty command table.
func NewCommandTable() *CommandTable {
	return &CommandTable{
		handlers:    make(map[string]CommandHandler),
		metadata:    make(map[string]CommandInfo),
		unavailable: make(map[string]bool),
		aliases:     make(map[string]string),
	}
}

// Register adds a command handler with metadata.
// Overwrites if the command name already exists.
func (t *CommandTable) Register(info CommandInfo, handler CommandHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[info.Name] = handler
	t.metadata[info.Name] = info
	delete(t.unavailable, info.Name)
}

// RegisterAlias maps a deprecated command name to its canonical replacement.
// Execute() resolves aliases transparently — callers using the old name get
// the same handler as the new name. Aliases do NOT appear in Commands() or
// AllNames() to keep help output clean. Has() returns true for aliases.
//
// Intended for the snake_case → camelCase migration: old names are kept as
// aliases for 2 releases, then removed.
func (t *CommandTable) RegisterAlias(oldName, canonicalName string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.aliases[oldName] = canonicalName
}

// RegisterUnavailable registers a command that exists but is not available in this
// operating mode. Execute() returns ErrUnavailable/503 instead of ErrNotFound/404.
// The command does NOT appear in Commands() (help output, autocomplete).
func (t *CommandTable) RegisterUnavailable(info CommandInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handlers[info.Name] = func(req CommandRequest) CommandResponse {
		return CommandResponse{
			Error:     fmt.Errorf("%s not available in this mode", info.Name),
			ErrorKind: ErrUnavailable,
		}
	}
	t.metadata[info.Name] = info
	t.unavailable[info.Name] = true
}

// resolveHandler looks up a handler by exact name, then by alias, then by
// case-insensitive match against registered names. Returns the handler and
// the canonical name, or nil if not found.
//
// Caller must hold at least t.mu.RLock().
func (t *CommandTable) resolveHandler(name string) (CommandHandler, string, bool) {
	// 1. Exact match (fast path for correctly-cased callers).
	if h, ok := t.handlers[name]; ok {
		return h, name, true
	}
	// 2. Alias (snake_case backward compat).
	if canonical, ok := t.aliases[name]; ok {
		if h, ok := t.handlers[canonical]; ok {
			return h, canonical, true
		}
	}
	// 3. Case-insensitive fallback — handles lowercased console input matching
	//    camelCase command names (e.g. "getpeers" → "getPeers").
	lower := strings.ToLower(name)
	for n, h := range t.handlers {
		if strings.ToLower(n) == lower {
			return h, n, true
		}
	}
	// 4. Case-insensitive alias lookup.
	for old, canonical := range t.aliases {
		if strings.ToLower(old) == lower {
			if h, ok := t.handlers[canonical]; ok {
				return h, canonical, true
			}
		}
	}
	return nil, "", false
}

// Execute runs a command by name and returns the response.
// Aliases and case-insensitive names are resolved transparently.
// If req.Ctx is set and already cancelled, Execute returns immediately
// without dispatching the handler — this prevents orphaned goroutines
// from mutating node state after the caller has given up.
func (t *CommandTable) Execute(req CommandRequest) CommandResponse {
	if req.Ctx != nil {
		if err := req.Ctx.Err(); err != nil {
			return CommandResponse{
				Error:     fmt.Errorf("command cancelled: %w", err),
				ErrorKind: ErrInternal,
			}
		}
	}

	t.mu.RLock()
	handler, canonical, exists := t.resolveHandler(req.Name)
	t.mu.RUnlock()

	if !exists {
		return CommandResponse{
			Error:     fmt.Errorf("unknown command: %s", req.Name),
			ErrorKind: ErrNotFound,
		}
	}
	req.Name = canonical
	return handler(req)
}

// Commands returns metadata for all available commands, sorted by name.
// Unavailable (mode-gated) commands are excluded from the list.
// Deterministic order is important for help output and UI autocomplete.
func (t *CommandTable) Commands() []CommandInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()

	cmds := make([]CommandInfo, 0, len(t.metadata))
	for _, info := range t.metadata {
		if !t.unavailable[info.Name] {
			cmds = append(cmds, info)
		}
	}
	sort.Slice(cmds, func(i, j int) bool {
		return cmds[i].Name < cmds[j].Name
	})
	return cmds
}

// TransportPolicyFor reports where a command may be called from, resolving
// aliases and casing exactly as Execute does — a policy that could be dodged
// by spelling the command differently would not be a policy. An unregistered
// name reports false; the caller decides whether that is a 404 or a refusal,
// and must NOT read the zero value as permission.
func (t *CommandTable) TransportPolicyFor(name string) (TransportPolicy, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, canonical, exists := t.resolveHandler(name)
	if !exists {
		return TransportAnyAuthenticated, false
	}
	return t.metadata[canonical].Transport, true
}

// Has returns true if the command is registered (directly, via alias, or
// case-insensitive match).
func (t *CommandTable) Has(name string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, _, exists := t.resolveHandler(name)
	return exists
}

// AllNames returns names of all registered commands, including unavailable ones.
// Sorted alphabetically for deterministic output.
func (t *CommandTable) AllNames() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	names := make([]string, 0, len(t.handlers))
	for name := range t.handlers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// RegisterAllCommands registers every command group into the table.
// This is the single registration point — used by the application bootstrap
// and by tests that need a fully populated CommandTable.
// Pass nil for chatlog, dmRouter, or metricsProvider to simulate standalone
// node mode — those commands are registered as unavailable (503, hidden from help).
//
// If node additionally implements RoutingProvider, ConnectionDiagnosticProvider,
// CaptureProvider, DatagramProvider, EndpointBindingProvider or
// EndpointDialDelayProvider, the
// corresponding command groups are registered; otherwise they become 503.
//
// All commands use camelCase names. Snake_case aliases are registered for
// backward compatibility and will be removed after 2 releases.
func RegisterAllCommands(t *CommandTable, node NodeProvider, chatlog ChatlogProvider, dmRouter DMRouterProvider, metricsProvider MetricsProvider) {
	RegisterSystemCommands(t, node)
	runtimeProvider, _ := node.(RuntimeMetricsProvider)
	RegisterRuntimeMetricsCommand(t, runtimeProvider)
	datagramStateProvider, _ := node.(DatagramRuntimeStateProvider)
	RegisterDatagramRuntimeStateCommand(t, datagramStateProvider)
	RegisterNetworkCommands(t, node)
	RegisterMeshCommands(t, node)
	RegisterIdentityCommands(t, node)
	RegisterMessageCommands(t, node, dmRouter, chatlog)
	RegisterGlobalPublisherCommand(t, nil)
	RegisterFileCommands(t, node, dmRouter)
	RegisterChatlogCommands(t, chatlog)
	RegisterNoticeCommands(t, node)
	RegisterMetricsCommands(t, metricsProvider)

	// Node optionally implements RoutingProvider and ConnectionDiagnosticProvider.
	// Extract via type assertion — nil means the feature is unavailable and
	// the corresponding commands are registered as 503.
	var rp RoutingProvider
	if r, ok := node.(RoutingProvider); ok {
		rp = r
	}
	RegisterRoutingCommands(t, rp)

	var cd ConnectionDiagnosticProvider
	if c, ok := node.(ConnectionDiagnosticProvider); ok {
		cd = c
	}
	RegisterConnectionCommands(t, cd)

	var cp CaptureProvider
	if c, ok := node.(CaptureProvider); ok {
		cp = c
	}
	RegisterCaptureCommands(t, cp)

	var dp DatagramProvider
	if d, ok := node.(DatagramProvider); ok {
		dp = d
	}
	RegisterDatagramCommands(t, dp)
	choices, _ := node.(datagramChoiceProvider)
	registerDatagramPreferences(t, choices)
	support, _ := node.(datagramSupportProvider)
	registerDatagramSupport(t, support)

	var ep EndpointBindingProvider
	if e, ok := node.(EndpointBindingProvider); ok {
		ep = e
	}
	RegisterEndpointBindingCommands(t, ep)

	var ip IdentityPinProvider
	if provider, ok := node.(IdentityPinProvider); ok {
		ip = provider
	}
	RegisterIdentityPinCommands(t, ip)

	// The marks belong to the client that owns the protection gate — the
	// same client that serves the chatlog; a node without one has neither.
	var cm ContactLayerMarkProvider
	if provider, ok := chatlog.(ContactLayerMarkProvider); ok {
		cm = provider
	}
	RegisterContactLayerCommands(t, cm)

	var cr ContactLayerReleaseProvider
	if provider, ok := chatlog.(ContactLayerReleaseProvider); ok {
		cr = provider
	}
	RegisterContactLayerReleaseCommands(t, cr)

	var dd EndpointDialDelayProvider
	if d, ok := node.(EndpointDialDelayProvider); ok {
		dd = d
	}
	RegisterEndpointDialDelayCommands(t, dd)

	registerSnakeCaseAliases(t)
}

// registerSnakeCaseAliases maps deprecated snake_case command names to their
// canonical camelCase replacements. Kept for 2 releases to give clients time
// to migrate. Remove after v0.18.
func registerSnakeCaseAliases(t *CommandTable) {
	aliases := map[string]string{
		"get_peers":                      "getPeers",
		"fetch_peer_health":              "fetchPeerHealth",
		"fetch_network_stats":            "fetchNetworkStats",
		"add_peer":                       "addPeer",
		"connect_only":                   "connectOnly",
		"fetch_reachable_ids":            "fetchReachableIds",
		"fetch_presence":                 "fetchPresence",
		"fetch_first_hop_guards":         "fetchFirstHopGuards",
		"resolve_identity":               "resolveIdentity",
		"resolve_identity_status":        "resolveIdentityStatus",
		"identity_backup":                "identityBackup",
		"identity_restore":               "identityRestore",
		"fetch_aggregate_status":         "fetchAggregateStatus",
		"fetch_relay_status":             "fetchRelayStatus",
		"fetch_identities":               "fetchIdentities",
		"fetch_contacts":                 "fetchContacts",
		"fetch_trusted_contacts":         "fetchTrustedContacts",
		"delete_trusted_contact":         "deleteTrustedContact",
		"import_contacts":                "importContacts",
		"fetch_messages":                 "fetchMessages",
		"fetch_message_ids":              "fetchMessageIds",
		"fetch_message":                  "fetchMessage",
		"fetch_inbox":                    "fetchInbox",
		"fetch_pending_messages":         "fetchPendingMessages",
		"fetch_delivery_receipts":        "fetchDeliveryReceipts",
		"fetch_dm_headers":               "fetchDmHeaders",
		"send_dm":                        "sendDm",
		"delete_dm":                      "deleteDm",
		"send_message":                   "sendMessage",
		"import_message":                 "importMessage",
		"send_delivery_receipt":          "sendDeliveryReceipt",
		"send_file_announce":             "sendFileAnnounce",
		"fetch_file_transfers":           "fetchFileTransfers",
		"fetch_all_file_transfers":       "fetchAllFileTransfers",
		"fetch_file_mapping":             "fetchFileMapping",
		"retry_file_chunk":               "retryFileChunk",
		"start_file_download":            "startFileDownload",
		"cancel_file_download":           "cancelFileDownload",
		"restart_file_download":          "restartFileDownload",
		"explain_file_route":             "explainFileRoute",
		"fetch_chatlog":                  "fetchChatlog",
		"fetch_chatlog_previews":         "fetchChatlogPreviews",
		"fetch_conversations":            "fetchConversations",
		"fetch_notices":                  "fetchNotices",
		"publish_notice":                 "publishNotice",
		"fetch_traffic_history":          "fetchTrafficHistory",
		"fetch_route_table":              "fetchRouteTable",
		"fetch_route_summary":            "fetchRouteSummary",
		"fetch_route_lookup":             "fetchRouteLookup",
		"get_datagram_runtime_state":     "getDatagramRuntimeState",
		"fetch_datagram_summary":         "fetchDatagramSummary",
		"set_datagram_peers":             "setDatagramPeers",
		"explain_datagram_support":       "explainDatagramSupport",
		"datagram_reachable":             "datagramReachable",
		"explain_datagram_route":         "explainDatagramRoute",
		"get_active_peers":               "getActivePeers",
		"get_active_connections":         "getActiveConnections",
		"list_peers":                     "listPeers",
		"list_banned":                    "listBanned",
		"record_peer_traffic_by_conn_id": "recordPeerTrafficByConnID",
		"record_peer_traffic_by_ip":      "recordPeerTrafficByIP",
		"record_all_peer_traffic":        "recordAllPeerTraffic",
		"stop_peer_traffic_recording":    "stopPeerTrafficRecording",
		// PIP-0001 integration: alternative spellings for callers that
		// follow the older or compact convention. The canonical
		// camelCase form is getNodeStatus.
		//
		// "nodestatus" must be a real alias (not just a case-insensitive
		// fallback): strings.ToLower("getNodeStatus") yields
		// "getnodestatus", so a caller posting {"command":"nodestatus"}
		// would otherwise miss every resolveHandler branch and get a
		// 404. The PIP doc and the snake-case-alias test both promise
		// this spelling works, so an explicit alias is the only fix.
		"nodestatus":         "getNodeStatus",
		"node_status":        "getNodeStatus",
		"get_node_status":    "getNodeStatus",
		"resourceusage":      "getResourceUsage",
		"resource_usage":     "getResourceUsage",
		"get_resource_usage": "getResourceUsage",

		"resourcebreakdown":      "getResourceBreakdown",
		"resource_breakdown":     "getResourceBreakdown",
		"get_resource_breakdown": "getResourceBreakdown",
	}
	for old, canonical := range aliases {
		t.RegisterAlias(old, canonical)
	}
}

// --- Helper constructors for building responses ---

// frameResponse serializes a protocol.Frame into a CommandResponse.
func frameResponse(frame protocol.Frame) CommandResponse {
	data, err := json.Marshal(frame)
	if err != nil {
		return internalError(fmt.Errorf("marshal frame: %w", err))
	}
	return CommandResponse{Data: data}
}

// connectOnlyTargetArg extracts the connectOnly pin target from a command's
// args, distinguishing three cases:
//   - target ABSENT (no "address", no "peers", or an empty "peers" list) →
//     returns "" with no error: the disable intent.
//   - target PRESENT and well-formed → returns the trimmed address string.
//   - target PRESENT but malformed (wrong JSON type) → returns an error so
//     the caller surfaces a 400 instead of silently disabling the pin.
//
// It accepts both the RPC "address" field and a raw wire "peers" array so that
// a pasted frame ({"type":"connect_only","peers":["host:port"]}) and an HTTP
// body ({"address":"host:port"}) are validated identically.
func connectOnlyTargetArg(args map[string]interface{}) (string, error) {
	if raw, ok := args["address"]; ok {
		s, ok := raw.(string)
		if !ok {
			return "", fmt.Errorf("address must be a string")
		}
		return strings.TrimSpace(s), nil
	}
	if raw, ok := args["peers"]; ok {
		list, ok := raw.([]interface{})
		if !ok {
			return "", fmt.Errorf("peers must be an array")
		}
		if len(list) == 0 {
			return "", nil
		}
		s, ok := list[0].(string)
		if !ok {
			return "", fmt.Errorf("peers[0] must be a string")
		}
		return strings.TrimSpace(s), nil
	}
	return "", nil
}

// jsonResponse serializes any value into a CommandResponse.
func jsonResponse(v interface{}) CommandResponse {
	data, err := json.Marshal(v)
	if err != nil {
		return internalError(fmt.Errorf("marshal response: %w", err))
	}
	return CommandResponse{Data: data}
}

// rawJSONResponse wraps a pre-serialized JSON string.
func rawJSONResponse(raw string) CommandResponse {
	return CommandResponse{Data: json.RawMessage(raw)}
}

// validationError creates a CommandResponse for caller-side input errors (400).
func validationError(err error) CommandResponse {
	return CommandResponse{Error: err, ErrorKind: ErrValidation}
}

// internalError creates a CommandResponse for provider/system failures (500).
func internalError(err error) CommandResponse {
	return CommandResponse{Error: err, ErrorKind: ErrInternal}
}

// unavailableError creates a CommandResponse for transient
// service-state rejections (503): the command exists and the
// input is well-formed, but the call cannot be served right now
// (e.g. a wipe in progress is blocking sends to the
// peer). Callers can retry once the underlying state clears.
func unavailableError(err error) CommandResponse {
	return CommandResponse{Error: err, ErrorKind: ErrUnavailable}
}

// ctxDone checks whether the command's context has been cancelled.
// Returns a cancellation CommandResponse and true when the caller should
// short-circuit, or a zero CommandResponse and false when the handler may
// proceed. This is called inside handler closures at the boundary before
// (and between) expensive operations so that abandoned console commands
// stop as early as possible without requiring deep context threading
// through HandleLocalFrame and its callees.
// waitForResolution polls resolve_identity_status until the resolution
// reaches a terminal lifecycle, flips usable, or the console budget runs
// out — whichever is first. The console is the ONE surface allowed to wait
// synchronously on a lookup; every other caller consumes the async events.
func waitForResolution(ctx context.Context, node NodeProvider, started protocol.Frame) protocol.Frame {
	const (
		waitBudget   = 8 * time.Second
		pollInterval = 300 * time.Millisecond
	)
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(waitBudget)
	latest := started
	for time.Now().Before(deadline) {
		if latest.Resolution != nil {
			lifecycle := domain.IdentityResolutionLifecycle(latest.Resolution.Lifecycle)
			if lifecycle.Terminal() || latest.Resolution.Usable {
				return latest
			}
		}
		select {
		case <-ctx.Done():
			return latest
		case <-time.After(pollInterval):
		}
		next := node.HandleLocalFrame(protocol.Frame{Type: "resolve_identity_status", ResolutionID: started.Resolution.ResolutionID})
		if next.Type == "error" {
			// The retained state expired mid-poll; the started reply is
			// still the honest answer.
			return latest
		}
		latest = next
	}
	return latest
}

// requestContext returns the request's context, or a non-cancellable one when
// the caller supplied none — CommandRequest documents a nil Ctx as "no
// cancellation", which is exactly what context.Background means.
func requestContext(req CommandRequest) context.Context {
	if req.Ctx == nil {
		return context.Background()
	}
	return req.Ctx
}

func ctxDone(req CommandRequest) (CommandResponse, bool) {
	if req.Ctx == nil {
		return CommandResponse{}, false
	}
	if err := req.Ctx.Err(); err != nil {
		return CommandResponse{
			Error:     fmt.Errorf("command cancelled: %w", err),
			ErrorKind: ErrInternal,
		}, true
	}
	return CommandResponse{}, false
}

// numericArg extracts a numeric argument that may arrive as float64 (JSON path)
// or as a string (key=value / positional path). Returns 0 and false when the
// key is absent or the value cannot be interpreted as a positive number.
func numericArg(args map[string]interface{}, key string) (int, bool) {
	v, exists := args[key]
	if !exists {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return int(n), n > 0
	case string:
		i, err := strconv.Atoi(n)
		return i, err == nil && i > 0
	default:
		return 0, false
	}
}

// frameFromArgs reconstructs a protocol.Frame from CommandRequest.Args.
// When raw JSON is pasted into the console, parseJSONFrame puts all fields
// into the args map. This helper round-trips through JSON to populate the
// typed Frame struct, preserving all wire fields without per-field mapping.
// The "type" field is set explicitly to ensure it matches the registered
// command name (args may contain a different-cased or absent "type").
func frameFromArgs(commandType string, args map[string]interface{}) (protocol.Frame, error) {
	if args == nil {
		return protocol.Frame{Type: commandType}, nil
	}
	data, err := json.Marshal(args)
	if err != nil {
		return protocol.Frame{}, fmt.Errorf("marshal args: %w", err)
	}
	var frame protocol.Frame
	if err := json.Unmarshal(data, &frame); err != nil {
		return protocol.Frame{}, fmt.Errorf("unmarshal frame: %w", err)
	}
	frame.Type = commandType
	return frame, nil
}

// --- Registration helpers for common patterns ---

// helpSchemaVersion is the version of the help response format.
// Bump when the structure of the help response changes (e.g. new fields
// in CommandInfo). This is NOT the protocol or client version — those
// are returned by the separate "version" command.
const helpSchemaVersion = "1.0"

// RegisterSystemCommands registers system commands and local diagnostics.
func RegisterSystemCommands(t *CommandTable, node NodeProvider) {
	registerBaselineClock(t)
	t.Register(
		CommandInfo{Name: "help", Description: "List all available RPC commands", Category: "system"},
		func(req CommandRequest) CommandResponse {
			return jsonResponse(map[string]interface{}{
				"commands": t.Commands(),
				"version":  helpSchemaVersion,
			})
		},
	)

	t.Register(
		CommandInfo{Name: "ping", Description: "Send local ping and receive pong response", Category: "system"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "ping"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "hello", Description: "Send hello frame to identify with peers", Category: "system"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{
				Type:                   "hello",
				Version:                config.ProtocolVersion,
				MinimumProtocolVersion: config.MinimumProtocolVersion,
				Client:                 "rpc",
				ClientVersion:          node.ClientVersion(),
				ClientBuild:            config.ClientVersionBuild,
			})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "version", Description: "Get client version and protocol version", Category: "system"},
		func(req CommandRequest) CommandResponse {
			return jsonResponse(map[string]interface{}{
				"client_version":   node.ClientVersion(),
				"protocol_version": config.ProtocolVersion,
				"node_address":     node.Address(),
			})
		},
	)

	// getNodeStatus is the PIP-0001 integration point for PirateCash
	// Core: a single authenticated RPC call that returns identity,
	// public-key material, protocol/version, peer count, and uptime.
	// Stages 1 and 2 of PIP-0001 use it as a liveness probe; stage 3
	// (v21 PoSe) will derive proof-of-service signatures from the
	// public_key reported here. See docs/rpc/system.md.
	//
	// Snake_case alias `node_status` is registered alongside the
	// canonical camelCase name; case-insensitive resolution
	// additionally accepts `nodestatus`, `nodeStatus`, and any other
	// case combination so PirateCash Core implementations can pick
	// whichever spelling matches their conventions.
	t.Register(
		CommandInfo{Name: "getNodeStatus", Description: "Get node identity, public keys, protocol/version, peer count, and uptime — PIP-0001 integration surface", Category: "system"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return jsonResponse(node.NodeStatus())
		},
	)

	t.Register(
		CommandInfo{Name: "getResourceUsage", Description: "Get process memory (sys/heap alloc/inuse/idle/released, GC metadata), cgroup memory limit+usage, live connection count, and uptime (machine-readable bytes/seconds plus human-formatted strings)", Category: "system"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return jsonResponse(node.ResourceUsage())
		},
	)

	// The companion of getResourceUsage, and deliberately not part of it:
	// that one answers "how much does this process hold" and is sampled once a
	// second by the desktop Info tab, while this one answers "who holds it"
	// and takes a lock in every state-owning domain to do so.
	t.Register(
		CommandInfo{
			Name:        "getResourceBreakdown",
			Description: "Get long-lived state broken down by subsystem (route plane, announce, datagram, delivery, sessions, knowledge, bans): exact container counts, per-entry cost, and the floor they imply, plus which subsystem dominates",
			Category:    "system",
		},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			breakdown, err := node.FetchResourceBreakdown()
			if err != nil {
				return internalError(err)
			}
			return CommandResponse{Data: breakdown}
		},
	)
}

// RegisterNetworkCommands registers getPeers, fetchPeerHealth, fetchNetworkStats,
// addPeer, fetchReachableIds, fetchAggregateStatus.
func RegisterNetworkCommands(t *CommandTable, node NodeProvider) {
	t.Register(
		CommandInfo{Name: "getPeers", Description: "Get list of connected peers", Category: "network"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "get_peers"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "fetchPeerHealth", Description: "Get peer health status", Category: "network"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_peer_health"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "fetchNetworkStats", Description: "Get aggregated network traffic statistics per peer and total", Category: "network"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_network_stats"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "addPeer", Description: "Add a new peer by address", Category: "network", Usage: "<address>"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			address, _ := req.Args["address"].(string)
			if strings.TrimSpace(address) == "" {
				return validationError(fmt.Errorf("address is required"))
			}
			reply := node.HandleLocalFrame(protocol.Frame{
				Type:  "add_peer",
				Peers: []string{address},
			})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "connectOnly", Description: "Pin outbound dialing to a single peer (drops all other outbound connections); empty argument or 'off' disables", Category: "network", Usage: "[<address>|off]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			// Resolve the optional target from either the RPC "address"
			// field or a raw wire "peers" array. A genuinely ABSENT target is
			// the disable intent; a target that is PRESENT but malformed
			// (wrong JSON type) is a 400 — not a silent disable.
			address, err := connectOnlyTargetArg(req.Args)
			if err != nil {
				return validationError(err)
			}
			return frameResponse(node.ConnectOnly(requestContext(req), address))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchReachableIds", Description: "Get identities reachable via mesh routing", Category: "network"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "fetch_reachable_ids"}))
		},
	)

	t.Register(
		CommandInfo{
			Name: "fetchPresence",
			// Deliberately spells out that this is NOT the routing answer:
			// the two were the same value for a long time, and the whole
			// point of the command is to show WHY a contact looks the way
			// it does — proven by their signature, or merely inferred from
			// a route that may outlive them.
			Description: "Per-contact presence with its source (proof / passive / route_fallback / …). Not the same as fetchReachableIds, which answers the routing question",
			Category:    "identity",
		},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "fetch_presence"}))
		},
	)

	t.Register(
		CommandInfo{
			Name: "fetchFirstHopGuards",
			// The counters are the point, not the list. The guard policy's
			// promises are about rates — how often the leading hop changed,
			// how far the set grew, how much traffic left through a
			// neighbour outside it — and each of those failures leaves an
			// ordinary looking set behind.
			Description: "The first-hop guard set and its counters: which neighbours carry this node's own probes, and whether the policy is actually holding",
			Category:    "identity",
		},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "fetch_first_hop_guards"}))
		},
	)

	t.Register(
		CommandInfo{Name: "resolveIdentity", Description: "Resolve an identity's keys via the mesh lookup (waits briefly for a terminal state)", Category: "identity", Usage: "<address>"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			address, _ := req.Args["address"].(string)
			if strings.TrimSpace(address) == "" {
				return validationError(fmt.Errorf("address is required"))
			}
			started := node.HandleLocalFrame(protocol.Frame{Type: "resolve_identity", Address: strings.TrimSpace(address)})
			if started.Type == "error" || started.Resolution == nil {
				return frameResponse(started)
			}
			// The console is the ONE place a synchronous wait is allowed
			// (docs/protocol/identity-lookup.md §4.9): poll the status until a
			// terminal, the usable flip or the deadline, whichever is first.
			return frameResponse(waitForResolution(req.Ctx, node, started))
		},
	)

	// Both identity-backup commands move BOTH private keys across a local
	// file boundary, so they are the two commands in this table that must
	// not be reachable from another host: TransportLoopbackOnly requires a
	// loopback socket AND a listener that demands credentials. The name (not
	// a path) is what confines the write to the node's backup directory —
	// see internal/core/node/identity_backup_store.go.
	t.Register(
		CommandInfo{
			Name:        "identityBackup",
			Description: "Write a versioned full identity backup (both private keys and the record seq) into the node's backup directory under the given name",
			Category:    "identity",
			Usage:       "<name>",
			Transport:   TransportLoopbackOnly,
		},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			name, _ := req.Args["backup_name"].(string)
			if strings.TrimSpace(name) == "" {
				return validationError(fmt.Errorf("backup name is required"))
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "identity_backup", BackupName: strings.TrimSpace(name)}))
		},
	)

	t.Register(
		CommandInfo{
			Name:        "identityRestore",
			Description: "Restore a named identity backup, optionally using a named signed self-record as sequence evidence; requires an app restart",
			Category:    "identity",
			Usage:       "<name> [prior-record-name]",
			Transport:   TransportLoopbackOnly,
		},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			name, _ := req.Args["backup_name"].(string)
			if strings.TrimSpace(name) == "" {
				return validationError(fmt.Errorf("backup name is required"))
			}
			var priorName string
			if value, supplied := req.Args["prior_record_name"]; supplied {
				var ok bool
				priorName, ok = value.(string)
				if !ok || strings.TrimSpace(priorName) == "" {
					return validationError(fmt.Errorf("prior record name must be a non-empty string"))
				}
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{
				Type: "identity_restore", BackupName: strings.TrimSpace(name), PriorRecordName: strings.TrimSpace(priorName),
			}))
		},
	)

	t.Register(
		CommandInfo{Name: "resolveIdentityStatus", Description: "Read the state of a running or recently finished identity resolution", Category: "identity", Usage: "<resolution_id>"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			id, _ := req.Args["resolution_id"].(string)
			if strings.TrimSpace(id) == "" {
				return validationError(fmt.Errorf("resolution_id is required"))
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "resolve_identity_status", ResolutionID: strings.TrimSpace(id)}))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchAggregateStatus", Description: "Get aggregate network health status (single source of truth for policy and UI)", Category: "network"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "fetch_aggregate_status"}))
		},
	)
}

// RegisterConnectionCommands registers getActivePeers, getActiveConnections,
// listPeers, listBanned.
// When the ConnectionDiagnosticProvider is nil (CM/PP not wired), commands
// are registered as unavailable — hidden from help/autocomplete and returning
// 503 on execution.
func RegisterConnectionCommands(t *CommandTable, cd ConnectionDiagnosticProvider) {
	activePeersInfo := CommandInfo{Name: "getActivePeers", Description: "Get ConnectionManager slot snapshot", Category: "network"}
	activeConnsInfo := CommandInfo{Name: "getActiveConnections", Description: "Get all live peer connections (inbound + outbound)", Category: "network"}
	listPeersInfo := CommandInfo{Name: "listPeers", Description: "Get all known peers with exclude reasons", Category: "network"}
	listBannedInfo := CommandInfo{Name: "listBanned", Description: "Get IP bans, local scores and per-peer remote bans with snapshot freshness", Category: "network", Transport: TransportLoopbackOnly}

	if cd == nil {
		t.RegisterUnavailable(activePeersInfo)
		t.RegisterUnavailable(activeConnsInfo)
		t.RegisterUnavailable(listPeersInfo)
		t.RegisterUnavailable(listBannedInfo)
		return
	}

	t.Register(activePeersInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := cd.ActivePeersJSON()
			if err != nil {
				return internalError(fmt.Errorf("active peers: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(activeConnsInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := cd.ActiveConnectionsJSON()
			if err != nil {
				return internalError(fmt.Errorf("active connections: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(listPeersInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := cd.ListPeersJSON()
			if err != nil {
				return internalError(fmt.Errorf("list peers: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(listBannedInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := readBanDiagnostics(requestContext(req), cd)
			if err != nil {
				return internalError(fmt.Errorf("list banned: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)
}

// RegisterMeshCommands registers relay and routing diagnostic commands.
func RegisterMeshCommands(t *CommandTable, node NodeProvider) {
	t.Register(
		CommandInfo{Name: "fetchRelayStatus", Description: "Get hop-by-hop relay subsystem status (active states, capable peers)", Category: "mesh"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_relay_status"})
			return frameResponse(reply)
		},
	)
}

// RegisterMetricsCommands registers fetch_traffic_history.
// When the metrics provider is nil (nodes that don't run a collector),
// the command is registered as unavailable — hidden from help/autocomplete
// and returning 503 on execution, consistent with other mode-gated commands.
func RegisterMetricsCommands(t *CommandTable, m MetricsProvider) {
	trafficHistoryInfo := CommandInfo{
		Name:        "fetchTrafficHistory",
		Description: "Get rolling traffic history (1 sample/sec, 1 hour window)",
		Category:    "metrics",
		Usage:       "fetchTrafficHistory [since=<RFC3339>] — with since, returns only samples strictly newer than the given timestamp",
	}

	if m == nil {
		t.RegisterUnavailable(trafficHistoryInfo)
		return
	}

	t.Register(trafficHistoryInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := m.TrafficSnapshot()

			// Optional incremental cursor: with "since", return only samples
			// strictly newer than the given timestamp. The desktop traffic
			// chart polls this once a second to append fresh collector
			// samples instead of computing its own deltas from the cached
			// (and potentially stale) network_stats snapshot — see
			// ConsoleWindow.appendNewTrafficSamples.
			//
			// The cursor is parsed as RFC3339 and compared as time.Time, so
			// any valid RFC3339 form works — including offset variants like
			// "+00:00" that denote the same instant as the collector's
			// canonical "...Z" output but would break a lexicographic
			// comparison.
			if since, ok := req.Args["since"].(string); ok && since != "" {
				sinceT, err := time.Parse(time.RFC3339, since)
				if err != nil {
					return validationError(fmt.Errorf("invalid since (want RFC3339): %w", err))
				}
				if reply.TrafficHistory != nil {
					// Work on a shallow copy of the history frame so providers
					// that return a shared frame are not mutated by filtering.
					th := *reply.TrafficHistory
					all := th.Samples
					// Samples are chronological; binary-search the first one
					// strictly after the cursor. Sample timestamps are written
					// by a single producer (TrafficHistory.Record) in RFC3339;
					// an unparseable timestamp is treated as not-newer and
					// stays excluded rather than failing the whole reply.
					lo := sort.Search(len(all), func(i int) bool {
						ts, err := time.Parse(time.RFC3339, all[i].Timestamp)
						return err == nil && ts.After(sinceT)
					})
					th.Samples = all[lo:]
					th.Count = len(all) - lo
					reply.TrafficHistory = &th
				}
			}
			return frameResponse(reply)
		},
	)
}

// RegisterIdentityCommands registers fetchIdentities, fetchContacts, fetchTrustedContacts.
func RegisterIdentityCommands(t *CommandTable, node NodeProvider) {
	t.Register(
		CommandInfo{Name: "fetchIdentities", Description: "Fetch all known identities", Category: "identity"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_identities"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "fetchContacts", Description: "Fetch all contacts", Category: "identity"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_contacts"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "fetchTrustedContacts", Description: "Fetch trusted contacts", Category: "identity"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "fetch_trusted_contacts"})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "deleteTrustedContact", Description: "Remove a trusted contact by address", Category: "identity", Usage: "<address>"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			address, _ := req.Args["address"].(string)
			if strings.TrimSpace(address) == "" {
				return validationError(fmt.Errorf("address is required"))
			}
			reply := node.HandleLocalFrame(protocol.Frame{Type: "delete_trusted_contact", Address: address})
			return frameResponse(reply)
		},
	)

	t.Register(
		CommandInfo{Name: "importContacts", Description: "Import contacts from a list of address/pubkey/boxkey entries", Category: "identity"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			frame, err := frameFromArgs("import_contacts", req.Args)
			if err != nil {
				return validationError(err)
			}
			if len(frame.Contacts) == 0 {
				return validationError(fmt.Errorf("contacts array is required"))
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)
}

// RegisterMessageCommands registers message-related commands.
// Commands requiring dmRouter are only registered when it is non-nil.
// chatlog is optional — when non-nil, send_dm validates reply_to references
// synchronously against the conversation history before queueing.
func RegisterMessageCommands(t *CommandTable, node NodeProvider, dmRouter DMRouterProvider, chatlog ChatlogProvider) {
	t.Register(
		CommandInfo{Name: "fetchMessages", Description: "Fetch messages from a topic (supports limit, offset via JSON)", Category: "message", Usage: "[topic]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			if strings.TrimSpace(topic) == "" {
				return validationError(fmt.Errorf("topic is required"))
			}
			frame := protocol.Frame{Type: "fetch_messages", Topic: topic}
			if limit, ok := numericArg(req.Args, "limit"); ok {
				frame.Limit = limit
			}
			if offset, ok := numericArg(req.Args, "offset"); ok {
				frame.Count = offset
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchMessageIds", Description: "Fetch message IDs from a topic (supports limit, offset via JSON)", Category: "message", Usage: "[topic]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			if strings.TrimSpace(topic) == "" {
				return validationError(fmt.Errorf("topic is required"))
			}
			frame := protocol.Frame{Type: "fetch_message_ids", Topic: topic}
			if limit, ok := numericArg(req.Args, "limit"); ok {
				frame.Limit = limit
			}
			if offset, ok := numericArg(req.Args, "offset"); ok {
				frame.Count = offset
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchMessage", Description: "Fetch a specific message", Category: "message", Usage: "<topic> <id>"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			id, _ := req.Args["id"].(string)
			if strings.TrimSpace(topic) == "" {
				return validationError(fmt.Errorf("topic is required"))
			}
			if strings.TrimSpace(id) == "" {
				return validationError(fmt.Errorf("id is required"))
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{
				Type:  "fetch_message",
				Topic: topic,
				ID:    id,
			}))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchInbox", Description: "Fetch inbox for a recipient (defaults to self; supports limit, offset via JSON)", Category: "message", Usage: "[topic] [recipient]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			if strings.TrimSpace(topic) == "" {
				return validationError(fmt.Errorf("topic is required"))
			}
			recipient, _ := req.Args["recipient"].(string)
			if strings.TrimSpace(recipient) == "" {
				recipient = node.Address()
			}
			frame := protocol.Frame{Type: "fetch_inbox", Topic: topic, Recipient: recipient}
			if limit, ok := numericArg(req.Args, "limit"); ok {
				frame.Limit = limit
			}
			if offset, ok := numericArg(req.Args, "offset"); ok {
				frame.Count = offset
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchPendingMessages", Description: "Fetch pending messages", Category: "message", Usage: "[topic]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			if strings.TrimSpace(topic) == "" {
				return validationError(fmt.Errorf("topic is required"))
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{
				Type:  "fetch_pending_messages",
				Topic: topic,
			}))
		},
	)

	t.Register(
		CommandInfo{Name: "fetchDeliveryReceipts", Description: "Fetch delivery receipts (defaults to self)", Category: "message", Usage: "[recipient]"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			recipient, _ := req.Args["recipient"].(string)
			if strings.TrimSpace(recipient) == "" {
				recipient = node.Address()
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{
				Type:      "fetch_delivery_receipts",
				Recipient: recipient,
			}))
		},
	)

	// fetch_dm_headers uses only node.HandleLocalFrame — always available.
	t.Register(
		CommandInfo{Name: "fetchDmHeaders", Description: "Fetch direct message headers", Category: "message"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{
				Type: "fetch_dm_headers",
			}))
		},
	)

	deleteDMInfo := CommandInfo{Name: "deleteDm", Description: "Delete a previously sent or received DM (locally and on the peer if the message flag allows)", Category: "message", Usage: "<peer> <message_id>"}
	if dmRouter != nil {
		t.Register(deleteDMInfo,
			func(req CommandRequest) CommandResponse {
				if r, done := ctxDone(req); done {
					return r
				}
				peer, _ := req.Args["peer"].(string)
				if strings.TrimSpace(peer) == "" {
					return validationError(fmt.Errorf("peer is required"))
				}
				recipient, err := domain.ParsePeerIdentity(strings.TrimSpace(peer))
				if err != nil {
					return validationError(fmt.Errorf("peer must be a valid peer identity: %w", err))
				}
				if recipient.IsZero() {
					return validationError(fmt.Errorf("peer must not be the zero peer identity"))
				}
				messageID, _ := req.Args["message_id"].(string)
				if strings.TrimSpace(messageID) == "" {
					return validationError(fmt.Errorf("message_id is required"))
				}
				targetID := domain.MessageID(messageID)
				if !targetID.IsValid() {
					return validationError(fmt.Errorf("message_id must be a valid UUID v4"))
				}
				route, err := dmRouter.SendMessageDelete(req.Ctx, recipient, targetID)
				if err != nil {
					return internalError(fmt.Errorf("delete dm: %w", err))
				}
				status := "deleted"
				message := "the local copy is gone; nothing is owed to the peer"
				if route.SchedulesPeerDeletion() {
					status = "deleted_pending_peer"
					message = "the local copy is gone; the peer-side deletion is scheduled and retried until they acknowledge it"
				}
				return jsonResponse(map[string]interface{}{
					"status":     status,
					"message":    message,
					"route":      string(route),
					"peer":       peer,
					"message_id": messageID,
				})
			},
		)
	} else {
		t.RegisterUnavailable(deleteDMInfo)
	}

	sendDMInfo := CommandInfo{Name: "sendDm", Description: "Send a direct message", Category: "message", Usage: "<to> <body>"}
	if dmRouter != nil {
		t.Register(sendDMInfo,
			func(req CommandRequest) CommandResponse {
				if r, done := ctxDone(req); done {
					return r
				}
				to, _ := req.Args["to"].(string)
				body, _ := req.Args["body"].(string)
				// Normalise once so the parse, the reply_to chatlog lookup and
				// the recipient all use the same canonical address.
				to = strings.TrimSpace(to)
				if strings.TrimSpace(to) == "" {
					return validationError(fmt.Errorf("to is required"))
				}
				recipient, err := domain.ParsePeerIdentity(strings.TrimSpace(to))
				if err != nil {
					return validationError(fmt.Errorf("to must be a valid peer identity: %w", err))
				}
				if recipient.IsZero() {
					return validationError(fmt.Errorf("to must not be the zero peer identity"))
				}
				if strings.TrimSpace(body) == "" {
					return validationError(fmt.Errorf("body is required"))
				}
				var replyTo string
				if raw, exists := req.Args["reply_to"]; exists {
					s, ok := raw.(string)
					if !ok {
						return validationError(fmt.Errorf("reply_to must be a string"))
					}
					replyTo = s
				}
				replyToID := domain.MessageID(replyTo)
				if !replyToID.IsValidOrEmpty() {
					return validationError(fmt.Errorf("reply_to must be a valid message ID (UUID v4)"))
				}
				if replyToID != "" && chatlog != nil {
					// A failed lookup is not an absent message. Folding the
					// two together told the client their reply target did not
					// exist whenever the context was cancelled or the database
					// was unhealthy — a validation error for something that
					// had never been established.
					found, err := chatlog.LookupEntryInConversation(commandContext(req), to, string(replyToID))
					if err != nil {
						return internalError(fmt.Errorf("reply_to lookup failed: %w", err))
					}
					if !found {
						return validationError(fmt.Errorf("reply_to references a message that does not exist in this conversation"))
					}
				}
				queued, err := dmRouter.SendMessage(commandContext(req), recipient, domain.OutgoingDM{
					Body:    body,
					ReplyTo: replyToID,
				})
				if err != nil {
					return sendDMRefusal(err)
				}
				return jsonResponse(SendDMAnswer{
					Status:     sendDMStatusPending,
					Message:    sendDMAnswerText[queued.Protection],
					To:         to,
					ID:         queued.ID,
					Protection: queued.Protection,
				})
			},
		)
	} else {
		t.RegisterUnavailable(sendDMInfo)
	}

	// Low-level message storage commands. These accept raw protocol frame fields
	// and delegate directly to HandleLocalFrame. Used by internal tooling and
	// raw JSON console input; normal users should prefer send_dm.
	t.Register(
		CommandInfo{Name: "sendMessage", Description: "Store an incoming message (raw frame)", Category: "message"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			frame, err := frameFromArgs("send_message", req.Args)
			if err != nil {
				return validationError(err)
			}
			if refusal, refused := refuseRawDirectMessage(req, dmRouter, frame); refused {
				return refusal
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)

	t.Register(
		CommandInfo{Name: "importMessage", Description: "Import a message without delivery side-effects (raw frame)", Category: "message"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			frame, err := frameFromArgs("import_message", req.Args)
			if err != nil {
				return validationError(err)
			}
			if refusal, refused := refuseRawDirectMessage(req, dmRouter, frame); refused {
				return refusal
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)

	t.Register(
		CommandInfo{Name: "sendDeliveryReceipt", Description: "Store a delivery receipt (raw frame)", Category: "message"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			frame, err := frameFromArgs("send_delivery_receipt", req.Args)
			if err != nil {
				return validationError(err)
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)
}

// sendDMAnswerText is the human half of the sendDm answer, by outcome; the
// machine half is SendDMAnswer.Protection.
var sendDMAnswerText = map[domain.SendProtectionOutcome]string{
	domain.SendProtectionQueued:      "message queued for delivery; actual send is asynchronous",
	domain.SendProtectionAwaitingKey: "message stored; it is sent once the recipient's post-quantum key is known",
}

// sendDMRefusal maps a refused send to its status by the error's type: a
// barrier that lifts by itself is a retry later, a message the send cannot
// carry is the caller's to fix, anything else is the node's fault.
func sendDMRefusal(err error) CommandResponse {
	wrapped := fmt.Errorf("send message: %w", err)
	switch {
	case errors.Is(err, service.ErrConversationDeleteInflight), errors.Is(err, service.ErrRouterShuttingDown):
		// Wipe-pending barrier is a transient service-state rejection, not
		// a malformed request — surface it as 503 so RPC clients know they
		// can retry once the wipe ends (the barrier lifts automatically on
		// success ack / abandonment).
		return unavailableError(wrapped)
	case errors.Is(err, service.ErrReplyToNotFound),
		errors.Is(err, service.ErrRecipientKeysUnknown),
		errors.Is(err, directmsg.ErrEnvelopeTooLarge):
		return validationError(wrapped)
	default:
		return internalError(wrapped)
	}
}

// refuseRawDirectMessage asks the DM router whether a raw frame may be
// stored. Without a router there is no contact layer requirement to break:
// a node without the client keeps none.
func refuseRawDirectMessage(req CommandRequest, dmRouter DMRouterProvider, frame protocol.Frame) (CommandResponse, bool) {
	ref := domain.MessageRef{Topic: frame.Topic, ID: frame.ID, Sender: frame.Address, Recipient: frame.Recipient}.TrimWireSpace()
	if dmRouter == nil || ref.Topic != "dm" {
		return CommandResponse{}, false
	}
	err := dmRouter.AdmitRawDirectMessage(commandContext(req), ref, strings.TrimSpace(frame.Body))
	switch {
	case err == nil:
		return CommandResponse{}, false
	case errors.Is(err, service.ErrClassicRefusedForRequiredLayer):
		return validationError(err), true
	default:
		return internalError(fmt.Errorf("admit raw direct message: %w", err)), true
	}
}

// registerFileAnnounceCommand registers the send_file_announce RPC command.
// The command constructs a file_announce DM — a user-visible message stored
// in chatlog with delivery receipts and gossip fallback, carrying file
// metadata (name, size, hash, content type) inside the encrypted envelope.
func registerFileAnnounceCommand(t *CommandTable, node NodeProvider, dmRouter DMRouterProvider) {
	info := CommandInfo{
		Name:        "sendFileAnnounce",
		Description: "Announce a file for transfer (sends file_announce DM)",
		Category:    "file",
		Usage:       "<to> <file_name> <file_size> <file_hash> [content_type] [body]",
	}

	if dmRouter == nil || node == nil {
		t.RegisterUnavailable(info)
		return
	}

	t.Register(info, func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		to, _ := req.Args["to"].(string)
		if strings.TrimSpace(to) == "" {
			return validationError(fmt.Errorf("to is required"))
		}
		recipient, err := domain.ParsePeerIdentity(strings.TrimSpace(to))
		if err != nil {
			return validationError(fmt.Errorf("to must be a valid peer identity: %w", err))
		}
		if recipient.IsZero() {
			return validationError(fmt.Errorf("to must not be the zero peer identity"))
		}

		fileName, _ := req.Args["file_name"].(string)
		if strings.TrimSpace(fileName) == "" {
			return validationError(fmt.Errorf("file_name is required"))
		}

		fileSizeRaw, ok := req.Args["file_size"]
		if !ok {
			return validationError(fmt.Errorf("file_size is required"))
		}
		fileSize, err := parseUint64Arg(fileSizeRaw)
		if err != nil {
			return validationError(fmt.Errorf("file_size: %w", err))
		}
		if fileSize == 0 {
			return validationError(fmt.Errorf("file_size must be greater than zero"))
		}

		fileHash, _ := req.Args["file_hash"].(string)
		if strings.TrimSpace(fileHash) == "" {
			return validationError(fmt.Errorf("file_hash is required"))
		}
		if err := domain.ValidateFileHash(fileHash); err != nil {
			return validationError(fmt.Errorf("file_hash: %w", err))
		}

		contentType, _ := req.Args["content_type"].(string)
		if strings.TrimSpace(contentType) == "" {
			contentType = "application/octet-stream"
		}

		body, _ := req.Args["body"].(string)
		if strings.TrimSpace(body) == "" {
			body = domain.FileDMBodySentinel
		}

		announcePayload := domain.FileAnnouncePayload{
			FileName:    fileName,
			FileSize:    fileSize,
			ContentType: contentType,
			FileHash:    fileHash,
		}
		commandData, err := json.Marshal(announcePayload)
		if err != nil {
			return internalError(fmt.Errorf("marshal file announce payload: %w", err))
		}

		// Validate the transmit file and reserve a sender quota slot
		// synchronously. The actual DM delivery and sender mapping
		// registration happen asynchronously inside SendFileAnnounce —
		// the response reflects only pre-send validation, not delivery.
		if err := dmRouter.SendFileAnnounce(commandContext(req), recipient, domain.OutgoingDM{
			Body:        body,
			Command:     domain.DMCommandFileAnnounce,
			CommandData: string(commandData),
		}, domain.FileAnnouncePayload{
			FileHash:    fileHash,
			FileName:    fileName,
			FileSize:    fileSize,
			ContentType: contentType,
		}, nil); err != nil {
			// Wipe-pending barrier — same 503 mapping as
			// send_dm so RPC clients see a transient
			// rejection (retry once the wipe ends) rather
			// than a 500 Internal Server Error.
			if errors.Is(err, service.ErrConversationDeleteInflight) {
				return unavailableError(fmt.Errorf("file announce failed: %w", err))
			}
			return internalError(fmt.Errorf("file announce failed: %w", err))
		}

		return jsonResponse(map[string]interface{}{
			"status":    "pending",
			"message":   "file announce validated and queued for delivery; actual send is asynchronous",
			"to":        to,
			"file_name": fileName,
			"file_size": fileSize,
			"file_hash": fileHash,
		})
	})
}

// parseUint64Arg converts a value that may arrive as float64 (JSON path) or
// string (key=value / positional) to uint64.
func parseUint64Arg(v interface{}) (uint64, error) {
	switch n := v.(type) {
	case float64:
		if n < 0 {
			return 0, fmt.Errorf("must be non-negative")
		}
		return uint64(n), nil
	case string:
		return strconv.ParseUint(n, 10, 64)
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}

// RegisterFileCommands registers file transfer commands.
// Includes send_file_announce plus observability commands for active transfers.
func RegisterFileCommands(t *CommandTable, node NodeProvider, dmRouter DMRouterProvider) {
	registerFileAnnounceCommand(t, node, dmRouter)

	transfersInfo := CommandInfo{Name: "fetchFileTransfers", Description: "List all active/pending file transfers", Category: "file"}
	allTransfersInfo := CommandInfo{Name: "fetchAllFileTransfers", Description: "List ALL file transfers including terminal states (completed, failed, tombstone) — powers the desktop file tab history", Category: "file"}
	mappingInfo := CommandInfo{Name: "fetchFileMapping", Description: "Show sender FileMapping table (no TransmitPath)", Category: "file"}
	retryInfo := CommandInfo{Name: "retryFileChunk", Description: "Force retry current pending chunk request", Category: "file", Usage: "<file_id>"}
	startInfo := CommandInfo{Name: "startFileDownload", Description: "Start downloading a previously announced file", Category: "file", Usage: "<file_id>"}
	cancelInfo := CommandInfo{Name: "cancelFileDownload", Description: "Cancel an active download and delete partial data", Category: "file", Usage: "<file_id>"}
	restartInfo := CommandInfo{Name: "restartFileDownload", Description: "Reset a failed download back to available for re-download", Category: "file", Usage: "<file_id>"}
	explainInfo := CommandInfo{Name: "explainFileRoute", Description: "Explain ranked next-hop plan a file command would use for the given destination identity (best, hops, protocol_version, connected_at, uptime_seconds)", Category: "file", Usage: "<identity>"}

	if node == nil {
		t.RegisterUnavailable(transfersInfo)
		t.RegisterUnavailable(allTransfersInfo)
		t.RegisterUnavailable(mappingInfo)
		t.RegisterUnavailable(retryInfo)
		t.RegisterUnavailable(startInfo)
		t.RegisterUnavailable(cancelInfo)
		t.RegisterUnavailable(restartInfo)
		t.RegisterUnavailable(explainInfo)
		return
	}

	t.Register(transfersInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := node.FetchFileTransfers()
			if err != nil {
				return internalError(fmt.Errorf("fetch file transfers: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(allTransfersInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := node.FetchAllFileTransfers()
			if err != nil {
				return internalError(fmt.Errorf("fetch all file transfers: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(mappingInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			data, err := node.FetchFileMappings()
			if err != nil {
				return internalError(fmt.Errorf("fetch file mappings: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)

	t.Register(retryInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			fileID, _ := req.Args["file_id"].(string)
			if strings.TrimSpace(fileID) == "" {
				return validationError(fmt.Errorf("file_id is required"))
			}
			if err := node.RetryFileChunk(domain.FileID(fileID)); err != nil {
				return internalError(fmt.Errorf("retry file chunk: %w", err))
			}
			return jsonResponse(map[string]interface{}{"status": "retried", "file_id": fileID})
		},
	)

	t.Register(startInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			fileID, _ := req.Args["file_id"].(string)
			if strings.TrimSpace(fileID) == "" {
				return validationError(fmt.Errorf("file_id is required"))
			}
			if err := node.StartFileDownload(domain.FileID(fileID)); err != nil {
				return internalError(fmt.Errorf("start file download: %w", err))
			}
			return jsonResponse(map[string]interface{}{"status": "downloading", "file_id": fileID})
		},
	)

	t.Register(cancelInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			fileID, _ := req.Args["file_id"].(string)
			if strings.TrimSpace(fileID) == "" {
				return validationError(fmt.Errorf("file_id is required"))
			}
			if err := node.CancelFileDownload(domain.FileID(fileID)); err != nil {
				return internalError(fmt.Errorf("cancel file download: %w", err))
			}
			return jsonResponse(map[string]interface{}{"status": "cancelled", "file_id": fileID})
		},
	)

	t.Register(restartInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			fileID, _ := req.Args["file_id"].(string)
			if strings.TrimSpace(fileID) == "" {
				return validationError(fmt.Errorf("file_id is required"))
			}
			if err := node.RestartFileDownload(domain.FileID(fileID)); err != nil {
				return internalError(fmt.Errorf("restart file download: %w", err))
			}
			return jsonResponse(map[string]interface{}{"status": "restarted", "file_id": fileID})
		},
	)

	t.Register(explainInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			identityArg, _ := req.Args["identity"].(string)
			identityArg = strings.TrimSpace(identityArg)
			if identityArg == "" {
				return validationError(fmt.Errorf("identity is required"))
			}
			// Parse the destination at the boundary so a typo from the
			// console does not leak into the file router as an empty/garbled
			// PeerIdentity. This is the same gate fetchRouteLookup uses,
			// keeping the two diagnostic surfaces consistent. ParsePeerIdentity
			// accepts the all-zero 40-hex form with nil error, so the explicit
			// IsZero gate is required to reject the absent sentinel.
			target, err := domain.ParsePeerIdentity(identityArg)
			if err != nil {
				return validationError(fmt.Errorf("identity must be a valid peer identity: %w", err))
			}
			if target.IsZero() {
				return validationError(fmt.Errorf("identity must not be the zero peer identity"))
			}
			data, err := node.ExplainFileRoute(target)
			if err != nil {
				return internalError(fmt.Errorf("explain file route: %w", err))
			}
			return CommandResponse{Data: data}
		},
	)
}

// RegisterChatlogCommands registers chatlog-related commands.
// When chatlog provider is nil, commands are registered as unavailable (503).
func RegisterChatlogCommands(t *CommandTable, chatlog ChatlogProvider) {
	chatlogInfo := CommandInfo{Name: "fetchChatlog", Description: "Fetch chatlog entries (defaults: topic=dm, all peers)", Category: "chatlog", Usage: "[topic] [peer_address]"}
	previewsInfo := CommandInfo{Name: "fetchChatlogPreviews", Description: "Fetch chatlog previews", Category: "chatlog"}
	conversationsInfo := CommandInfo{Name: "fetchConversations", Description: "Fetch conversations", Category: "chatlog"}

	if chatlog == nil {
		t.RegisterUnavailable(chatlogInfo)
		t.RegisterUnavailable(previewsInfo)
		t.RegisterUnavailable(conversationsInfo)
		return
	}

	t.Register(chatlogInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			topic, _ := req.Args["topic"].(string)
			peerAddress, _ := req.Args["peer_address"].(string)
			// Normalise once so validation, the IsZero gate and the gateway
			// call all see the same canonical value (a padded valid identity
			// must not 400, and whitespace-only must collapse to "all entries"
			// rather than reaching the gateway as a 500).
			peerAddress = strings.TrimSpace(peerAddress)
			if strings.TrimSpace(topic) == "" {
				topic = "dm"
			}
			// peer_address is optional: empty string returns all entries for the
			// topic, matching the old desktop console behavior
			// (consoleFetchChatlog). When non-empty it must be a real peer
			// identity — validate at the boundary so a malformed or all-zero
			// value returns 400 here rather than surfacing as a 500 from the
			// gateway (which keeps its own check as defense-in-depth).
			// ParsePeerIdentity accepts the all-zero 40-hex form with nil error,
			// so the explicit IsZero gate is required.
			if strings.TrimSpace(peerAddress) != "" {
				peer, err := domain.ParsePeerIdentity(peerAddress)
				if err != nil {
					return validationError(fmt.Errorf("peer_address must be a valid peer identity: %w", err))
				}
				if peer.IsZero() {
					return validationError(fmt.Errorf("peer_address must not be the zero peer identity"))
				}
			}
			entries, err := chatlog.FetchChatlog(commandContext(req), topic, peerAddress)
			if err != nil {
				return internalError(fmt.Errorf("fetch chatlog: %w", err))
			}
			return rawJSONResponse(entries)
		},
	)

	t.Register(previewsInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			previews, err := chatlog.FetchChatlogPreviews(commandContext(req))
			if err != nil {
				return internalError(fmt.Errorf("fetch chatlog previews: %w", err))
			}
			return rawJSONResponse(previews)
		},
	)

	t.Register(conversationsInfo,
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			conversations, err := chatlog.FetchConversations(commandContext(req))
			if err != nil {
				return internalError(fmt.Errorf("fetch conversations: %w", err))
			}
			return rawJSONResponse(conversations)
		},
	)
}

// RegisterNoticeCommands registers notice-related commands.
func RegisterNoticeCommands(t *CommandTable, node NodeProvider) {
	t.Register(
		CommandInfo{Name: "fetchNotices", Description: "Fetch all notices", Category: "notice"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			return frameResponse(node.HandleLocalFrame(protocol.Frame{Type: "fetch_notices"}))
		},
	)

	t.Register(
		CommandInfo{Name: "publishNotice", Description: "Publish an encrypted notice with TTL (raw frame)", Category: "notice"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			frame, err := frameFromArgs("publish_notice", req.Args)
			if err != nil {
				return validationError(err)
			}
			if strings.TrimSpace(frame.Ciphertext) == "" {
				return validationError(fmt.Errorf("ciphertext is required"))
			}
			if frame.TTLSeconds <= 0 {
				return validationError(fmt.Errorf("ttl_seconds must be positive"))
			}
			return frameResponse(node.HandleLocalFrame(frame))
		},
	)
}

// RegisterDesktopOverrides registers the transport-level hello override when
// a DiagnosticProvider is available.
//
// Raw commands (ping, getPeers) are NOT overridden. They retain their base
// semantics regardless of whether the node runs in desktop or standalone
// mode. This ensures "one name = one contract" across all transports.
//
// The hello override is a transport-level concern (Client: "desktop" vs
// Client: "rpc") and does not violate the taxonomy — it changes identity
// metadata, not the semantic contract of the command.
//
// Call this AFTER RegisterAllCommands. Pass nil diag to skip (standalone node).
// Both diag and node must be non-nil when overrides are enabled — the hello
// override calls node.HandleLocalFrame to send the enriched identity frame.
func RegisterDesktopOverrides(t *CommandTable, diag DiagnosticProvider, node NodeProvider) {
	if diag == nil {
		return
	}
	if node == nil {
		panic("rpc: RegisterDesktopOverrides requires non-nil NodeProvider when DiagnosticProvider is set")
	}

	// --- Transport-level hello override (not a semantic fork) ---

	t.Register(
		CommandInfo{Name: "hello", Description: "Send hello frame to identify with peers", Category: "system"},
		func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			reply := node.HandleLocalFrame(protocol.Frame{
				Type:                   "hello",
				Version:                config.ProtocolVersion,
				MinimumProtocolVersion: config.MinimumProtocolVersion,
				Client:                 "desktop",
				ClientVersion:          strings.ReplaceAll(diag.DesktopVersion(), " ", "-"),
				ClientBuild:            config.ClientVersionBuild,
			})
			return frameResponse(reply)
		},
	)
}
