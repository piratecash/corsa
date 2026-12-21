package rpc

import (
	"encoding/json"
	"fmt"
	"strings"
)

// canonicalNames maps lowercased command tokens to their canonical camelCase form.
// ParseConsoleInput lowercases user input for case-insensitive matching, then
// normalizes via this table so that callers (rpc.Client, desktop console, CLI)
// always emit the canonical name — not a deprecated snake_case alias.
//
// Commands absent from this map (e.g., "help", "ping") are already lowercase-canonical.
var canonicalNames = map[string]string{
	"getpeers":                   "getPeers",
	"fetchpeerhealth":            "fetchPeerHealth",
	"fetchnetworkstats":          "fetchNetworkStats",
	"addpeer":                    "addPeer",
	"connectonly":                "connectOnly",
	"fetchreachableids":          "fetchReachableIds",
	"resolveidentity":            "resolveIdentity",
	"resolveidentitystatus":      "resolveIdentityStatus",
	"identitybackup":             "identityBackup",
	"identityrestore":            "identityRestore",
	"fetchrelaystatus":           "fetchRelayStatus",
	"fetchidentities":            "fetchIdentities",
	"fetchcontacts":              "fetchContacts",
	"fetchtrustedcontacts":       "fetchTrustedContacts",
	"deletetrustedcontact":       "deleteTrustedContact",
	"importcontacts":             "importContacts",
	"fetchmessages":              "fetchMessages",
	"fetchmessageids":            "fetchMessageIds",
	"fetchmessage":               "fetchMessage",
	"fetchinbox":                 "fetchInbox",
	"fetchpendingmessages":       "fetchPendingMessages",
	"fetchdeliveryreceipts":      "fetchDeliveryReceipts",
	"fetchdmheaders":             "fetchDmHeaders",
	"senddm":                     "sendDm",
	"sendmessage":                "sendMessage",
	"importmessage":              "importMessage",
	"senddeliveryreceipt":        "sendDeliveryReceipt",
	"sendfileannounce":           "sendFileAnnounce",
	"fetchfiletransfers":         "fetchFileTransfers",
	"fetchallfiletransfers":      "fetchAllFileTransfers",
	"fetchfilemapping":           "fetchFileMapping",
	"retryfilechunk":             "retryFileChunk",
	"startfiledownload":          "startFileDownload",
	"cancelfiledownload":         "cancelFileDownload",
	"restartfiledownload":        "restartFileDownload",
	"explainfileroute":           "explainFileRoute",
	"fetchchatlog":               "fetchChatlog",
	"fetchchatlogpreviews":       "fetchChatlogPreviews",
	"fetchconversations":         "fetchConversations",
	"fetchnotices":               "fetchNotices",
	"publishnotice":              "publishNotice",
	"fetchtraffichistory":        "fetchTrafficHistory",
	"fetchroutetable":            "fetchRouteTable",
	"fetchroutesummary":          "fetchRouteSummary",
	"getdhtstats":                "getDHTStats",
	"fetchroutelookup":           "fetchRouteLookup",
	"getdatagramruntimestate":    "getDatagramRuntimeState",
	"get_datagram_runtime_state": "getDatagramRuntimeState",
	"fetchdatagramsummary":       "fetchDatagramSummary",
	"setdatagrampeers":           "setDatagramPeers",
	"explaindatagramsupport":     "explainDatagramSupport",
	"datagramreachable":          "datagramReachable",
	"explaindatagramroute":       "explainDatagramRoute",
	"listendpointbindings":       "listEndpointBindings",
	"removeendpointbinding":      "removeEndpointBinding",
	"demoteendpointbindings":     "demoteEndpointBindings",
	"listendpointdialdelays":     "listEndpointDialDelays",
	"retryendpointdial":          "retryEndpointDial",
	// snake_case input (already lowercase) → canonical camelCase.
	"get_peers":                "getPeers",
	"fetch_peer_health":        "fetchPeerHealth",
	"fetch_network_stats":      "fetchNetworkStats",
	"add_peer":                 "addPeer",
	"connect_only":             "connectOnly",
	"fetch_reachable_ids":      "fetchReachableIds",
	"fetch_presence":           "fetchPresence",
	"fetch_first_hop_guards":   "fetchFirstHopGuards",
	"resolve_identity":         "resolveIdentity",
	"resolve_identity_status":  "resolveIdentityStatus",
	"identity_backup":          "identityBackup",
	"identity_restore":         "identityRestore",
	"fetch_relay_status":       "fetchRelayStatus",
	"fetch_identities":         "fetchIdentities",
	"fetch_contacts":           "fetchContacts",
	"fetch_trusted_contacts":   "fetchTrustedContacts",
	"delete_trusted_contact":   "deleteTrustedContact",
	"import_contacts":          "importContacts",
	"fetch_messages":           "fetchMessages",
	"fetch_message_ids":        "fetchMessageIds",
	"fetch_message":            "fetchMessage",
	"fetch_inbox":              "fetchInbox",
	"fetch_pending_messages":   "fetchPendingMessages",
	"fetch_delivery_receipts":  "fetchDeliveryReceipts",
	"fetch_dm_headers":         "fetchDmHeaders",
	"send_dm":                  "sendDm",
	"send_message":             "sendMessage",
	"import_message":           "importMessage",
	"send_delivery_receipt":    "sendDeliveryReceipt",
	"send_file_announce":       "sendFileAnnounce",
	"fetch_file_transfers":     "fetchFileTransfers",
	"fetch_all_file_transfers": "fetchAllFileTransfers",
	"fetch_file_mapping":       "fetchFileMapping",
	"retry_file_chunk":         "retryFileChunk",
	"start_file_download":      "startFileDownload",
	"cancel_file_download":     "cancelFileDownload",
	"restart_file_download":    "restartFileDownload",
	"explain_file_route":       "explainFileRoute",
	"fetch_chatlog":            "fetchChatlog",
	"fetch_chatlog_previews":   "fetchChatlogPreviews",
	"fetch_conversations":      "fetchConversations",
	"fetch_notices":            "fetchNotices",
	"publish_notice":           "publishNotice",
	"fetch_traffic_history":    "fetchTrafficHistory",
	"fetch_route_table":        "fetchRouteTable",
	"fetch_route_summary":      "fetchRouteSummary",
	"fetch_route_lookup":       "fetchRouteLookup",
	"fetch_datagram_summary":   "fetchDatagramSummary",
	"set_datagram_peers":       "setDatagramPeers",
	"explain_datagram_support": "explainDatagramSupport",
	"datagram_reachable":       "datagramReachable",
	"explain_datagram_route":   "explainDatagramRoute",
	// Traffic capture commands — camelCase (lowered) aliases.
	"recordpeertrafficbyconnid": "recordPeerTrafficByConnID",
	"recordpeertrafficbyip":     "recordPeerTrafficByIP",
	"recordallpeertraffic":      "recordAllPeerTraffic",
	"stoppeertrafficrecording":  "stopPeerTrafficRecording",
	// Traffic capture commands — snake_case aliases.
	"record_peer_traffic_by_conn_id": "recordPeerTrafficByConnID",
	"record_peer_traffic_by_ip":      "recordPeerTrafficByIP",
	"record_all_peer_traffic":        "recordAllPeerTraffic",
	"stop_peer_traffic_recording":    "stopPeerTrafficRecording",
}

// canonicalize returns the canonical camelCase form of a lowercased command name.
// If the name is not in the lookup table (e.g. "help", "ping"), it is returned as-is.
func canonicalize(lowered string) string {
	if canonical, ok := canonicalNames[lowered]; ok {
		return canonical
	}
	return lowered
}

// ParseConsoleInput converts a raw console command string (e.g. "send_dm addr hello world")
// into a CommandRequest with named args that CommandTable can execute directly.
// Used by both the UI console (in-process) and rpc.Client (over HTTP via /exec).
//
// Supports three input formats:
//   - Named command:   "send_dm addr hello world" (positional args mapped to named args)
//   - Key=value:       "send_dm to=addr body=hello reply_to=a1b2c3d4-e5f6-4a7b-8c9d-e0f1a2b3c4d5" (all tokens are key=value)
//   - Raw JSON frame:  {"type":"ping"} (type becomes command name, all fields become args)
//
// Key=value mode is auto-detected when every token after the command contains '='
// with a non-empty key. If any token is bare, the entire input is treated as positional.
//
// Command names are case-insensitive: "HELP", "Help", "help" all work.
func ParseConsoleInput(input string) (CommandRequest, error) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return CommandRequest{}, fmt.Errorf("empty command")
	}

	// Raw JSON frame: {"type": "ping", ...}
	// Extract "type" as command name, pass all fields as args.
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		return parseJSONFrame(trimmed)
	}

	// Quote-aware tokenization: handles body="hello world" as a single token.
	// Used for key=value detection. Falls back to strings.Fields for positional.
	allTokens, quoteErr := splitQuotedTokens(trimmed)
	if quoteErr != nil {
		return CommandRequest{}, quoteErr
	}
	if len(allTokens) == 0 {
		return CommandRequest{}, fmt.Errorf("empty command")
	}
	lowered := strings.ToLower(strings.TrimSpace(allTokens[0]))
	if lowered == "" {
		return CommandRequest{}, fmt.Errorf("empty command")
	}
	command := canonicalize(lowered)
	quotedTokens := allTokens[1:]

	if args, ok := tryParseKeyValue(quotedTokens); ok {
		return CommandRequest{Name: command, Args: args}, nil
	}

	// Positional fallback: use simple whitespace split (no quote handling)
	// to preserve backward-compatible multi-word body joining.
	fields := strings.Fields(trimmed)
	positional := fields[1:]

	// mapPositionalArgs uses lowercased tokens for switch matching.
	args, err := mapPositionalArgs(lowered, positional)
	if err != nil {
		return CommandRequest{}, err
	}

	return CommandRequest{
		Name: command,
		Args: args,
	}, nil
}

// splitQuotedTokens splits input on whitespace but preserves quoted segments.
// Both double quotes and single quotes are supported. The quotes themselves
// are stripped from the returned tokens.
//
// Backslash escapes are recognized inside quoted segments: \" produces a
// literal double quote, \' a literal single quote, and \\ a literal
// backslash. Outside quotes, backslash has no special meaning.
//
// Returns an error if a quoted segment is not closed before the end of input.
func splitQuotedTokens(input string) ([]string, error) {
	var tokens []string
	var current strings.Builder
	inQuote := false
	var quoteChar byte

	for i := 0; i < len(input); i++ {
		ch := input[i]
		switch {
		case inQuote:
			if ch == '\\' && i+1 < len(input) {
				next := input[i+1]
				if next == quoteChar || next == '\\' {
					current.WriteByte(next)
					i++
				} else {
					current.WriteByte(ch)
				}
			} else if ch == quoteChar {
				inQuote = false
			} else {
				current.WriteByte(ch)
			}
		case ch == '"' || ch == '\'':
			inQuote = true
			quoteChar = ch
		case ch == ' ' || ch == '\t':
			if current.Len() > 0 {
				tokens = append(tokens, current.String())
				current.Reset()
			}
		default:
			current.WriteByte(ch)
		}
	}
	if inQuote {
		return nil, fmt.Errorf("unterminated %c quote", quoteChar)
	}
	if current.Len() > 0 {
		tokens = append(tokens, current.String())
	}
	return tokens, nil
}

// tryParseKeyValue attempts to parse all tokens as key=value pairs.
// Returns the map and true if every token has '=' with a non-empty key.
// Returns nil and false if any token is bare — caller should fall through
// to positional parsing.
//
// Values are always stored as strings. Typed JSON values (numbers, booleans,
// arrays) are handled by the JSON frame path (parseJSONFrame); key=value
// mode is a console convenience where every value is text.
func tryParseKeyValue(tokens []string) (map[string]interface{}, bool) {
	if len(tokens) == 0 {
		return nil, false
	}
	for _, tok := range tokens {
		idx := strings.IndexByte(tok, '=')
		if idx < 1 {
			return nil, false
		}
	}
	m := make(map[string]interface{}, len(tokens))
	for _, tok := range tokens {
		idx := strings.IndexByte(tok, '=')
		key := tok[:idx]
		value := tok[idx+1:]
		m[key] = value
	}
	return m, true
}

// parseJSONFrame parses a raw JSON object as a command request.
// The "type" field becomes the command name; all fields are passed as args.
//
// Protocol frame field names are normalized to RPC arg names so that users
// can paste real wire frames (e.g. {"type":"add_peer","peers":["host:port"]})
// and have them work through the RPC handler layer.
func parseJSONFrame(input string) (CommandRequest, error) {
	var fields map[string]interface{}
	if err := json.Unmarshal([]byte(input), &fields); err != nil {
		return CommandRequest{}, fmt.Errorf("invalid JSON frame: %w", err)
	}

	frameType, _ := fields["type"].(string)
	if strings.TrimSpace(frameType) == "" {
		return CommandRequest{}, fmt.Errorf("JSON frame requires a 'type' field")
	}

	lowered := strings.ToLower(frameType)
	normalizeFrameArgs(lowered, fields)

	return CommandRequest{
		Name: canonicalize(lowered),
		Args: fields,
	}, nil
}

// normalizeFrameArgs translates protocol frame field names to RPC arg names.
//
// The protocol wire format and the RPC handler contract use different field
// names for the same data. For example, the add_peer protocol frame carries
// addresses in a "peers" array, but the RPC handler expects a single "address"
// string. This function bridges that gap so users can paste raw wire frames
// into the console and have them dispatched correctly.
//
// Rules:
//   - Aliases are only applied when the RPC-expected field is absent.
//   - If both the frame field and the RPC field are present, the RPC field wins.
//   - The "count" → "offset" alias applies to all commands that support pagination.
func normalizeFrameArgs(command string, args map[string]interface{}) {
	// Match both camelCase (canonical) and snake_case (deprecated alias).
	cmd := strings.ToLower(command)
	switch cmd {
	case "addpeer", "add_peer", "connectonly", "connect_only":
		// Wire: {"peers": ["host:port"]}  →  RPC: {"address": "host:port"}.
		// For connect_only an absent/empty peers list leaves address unset,
		// which the handler reads as the disable intent.
		if _, has := args["address"]; !has {
			if peers, ok := args["peers"]; ok {
				if list, ok := peers.([]interface{}); ok && len(list) > 0 {
					if addr, ok := list[0].(string); ok {
						args["address"] = addr
					}
				}
			}
		}

	case "senddm", "send_dm":
		// Wire: {"recipient": "addr"}  →  RPC: {"to": "addr"}
		if _, has := args["to"]; !has {
			if recipient, ok := args["recipient"].(string); ok {
				args["to"] = recipient
			}
		}

	case "fetchchatlog", "fetch_chatlog":
		// Wire: {"address": "addr"}  →  RPC: {"peer_address": "addr"}
		if _, has := args["peer_address"]; !has {
			if addr, ok := args["address"].(string); ok {
				args["peer_address"] = addr
			}
		}
	}

	// Pagination: wire uses "count", RPC handlers read "offset".
	if _, has := args["offset"]; !has {
		if count, ok := args["count"]; ok {
			args["offset"] = count
		}
	}
}

// mapPositionalArgs converts positional CLI arguments to a named args map
// based on the command's expected parameter layout.
//
// Command names are matched case-insensitively to support both camelCase
// (canonical) and snake_case (deprecated alias) input from the console.
func mapPositionalArgs(command string, args []string) (map[string]interface{}, error) {
	// Normalize to lowercase for matching — camelCase and snake_case both work.
	cmd := strings.ToLower(command)

	noArgCommands := map[string]bool{
		"help": true, "ping": true, "hello": true, "version": true,
		// camelCase (lowered)
		"getpeers": true, "fetchpeerhealth": true, "fetchnetworkstats": true,
		"fetchidentities": true, "fetchcontacts": true, "fetchtrustedcontacts": true,
		"fetchnotices": true, "fetchchatlogpreviews": true, "fetchconversations": true,
		"fetchdmheaders": true, "fetchrelaystatus": true,
		"getdhtstats": true, "fetchroutetable": true, "fetchroutesummary": true, "fetchdatagramsummary": true,
		"fetchtraffichistory": true, "fetchreachableids": true,
		// PIP-0001 integration probe — both spellings recognised.
		"getnodestatus": true, "nodestatus": true,
		// snake_case (deprecated, kept for 2 releases)
		"get_peers": true, "fetch_peer_health": true, "fetch_network_stats": true,
		"fetch_identities": true, "fetch_contacts": true, "fetch_trusted_contacts": true,
		"fetch_notices": true, "fetch_chatlog_previews": true, "fetch_conversations": true,
		"fetch_dm_headers": true, "fetch_relay_status": true,
		"fetch_route_table": true, "fetch_route_summary": true, "fetch_datagram_summary": true,
		"fetch_traffic_history": true, "fetch_reachable_ids": true,
		"fetch_presence":         true,
		"fetch_first_hop_guards": true,
		"node_status":            true, "get_node_status": true,
		// recordAllPeerTraffic with no args uses default format.
		"recordallpeertraffic": true, "record_all_peer_traffic": true,
	}

	if noArgCommands[cmd] {
		if len(args) > 0 {
			return nil, fmt.Errorf("%s takes no arguments", command)
		}
		return nil, nil
	}

	switch cmd {
	case "addpeer", "add_peer":
		if len(args) < 1 {
			return nil, fmt.Errorf("addPeer requires address argument")
		}
		return map[string]interface{}{"address": args[0]}, nil

	case "deletetrustedcontact", "delete_trusted_contact":
		if len(args) < 1 {
			return nil, fmt.Errorf("deleteTrustedContact requires address argument")
		}
		return map[string]interface{}{"address": args[0]}, nil

	case "resolveidentity", "resolve_identity":
		if len(args) < 1 {
			return nil, fmt.Errorf("resolveIdentity requires address argument")
		}
		return map[string]interface{}{"address": args[0]}, nil

	case "resolveidentitystatus", "resolve_identity_status":
		if len(args) < 1 {
			return nil, fmt.Errorf("resolveIdentityStatus requires resolution_id argument")
		}
		return map[string]interface{}{"resolution_id": args[0]}, nil

	// A NAME, not a path: the node maps it into its own backup directory.
	case "identitybackup", "identity_backup":
		if len(args) < 1 {
			return nil, fmt.Errorf("identityBackup requires a backup name argument")
		}
		return map[string]interface{}{"backup_name": args[0]}, nil

	case "identityrestore", "identity_restore":
		if len(args) < 1 || len(args) > 2 {
			return nil, fmt.Errorf("identityRestore takes a backup name and an optional prior record name")
		}
		params := map[string]interface{}{"backup_name": args[0]}
		if len(args) == 2 {
			params["prior_record_name"] = args[1]
		}
		return params, nil

	case "connectonly", "connect_only":
		// Optional single argument: an address pins egress to that peer; no
		// argument (or "off") clears the pin. An empty address propagates the
		// disable intent to the node's connect_only handler.
		if len(args) > 1 {
			return nil, fmt.Errorf("connectOnly takes at most one argument")
		}
		return map[string]interface{}{"address": stringArgOrDefault(args, 0, "")}, nil

	case "fetchmessages", "fetch_messages":
		topic := stringArgOrDefault(args, 0, "global")
		return map[string]interface{}{"topic": topic}, nil

	case "fetchmessageids", "fetch_message_ids":
		topic := stringArgOrDefault(args, 0, "global")
		return map[string]interface{}{"topic": topic}, nil

	case "fetchmessage", "fetch_message":
		if len(args) < 2 {
			return nil, fmt.Errorf("fetchMessage requires topic and id arguments")
		}
		return map[string]interface{}{"topic": args[0], "id": strings.Join(args[1:], " ")}, nil

	case "fetchinbox", "fetch_inbox":
		topic := stringArgOrDefault(args, 0, "dm")
		result := map[string]interface{}{"topic": topic}
		if len(args) > 1 {
			result["recipient"] = args[1]
		}
		return result, nil

	case "fetchpendingmessages", "fetch_pending_messages":
		topic := stringArgOrDefault(args, 0, "dm")
		return map[string]interface{}{"topic": topic}, nil

	case "fetchdeliveryreceipts", "fetch_delivery_receipts":
		result := map[string]interface{}{}
		if len(args) > 0 {
			result["recipient"] = args[0]
		}
		return result, nil

	case "fetchchatlog", "fetch_chatlog":
		topic := stringArgOrDefault(args, 0, "dm")
		result := map[string]interface{}{"topic": topic}
		if len(args) > 1 {
			result["peer_address"] = args[1]
		}
		return result, nil

	case "senddm", "send_dm":
		if len(args) < 2 {
			return nil, fmt.Errorf("sendDm requires to and body arguments")
		}
		return map[string]interface{}{"to": args[0], "body": strings.Join(args[1:], " ")}, nil

	case "fetchroutelookup", "fetch_route_lookup":
		if len(args) < 1 {
			return nil, fmt.Errorf("fetchRouteLookup requires identity argument")
		}
		if len(args) > 1 {
			return nil, fmt.Errorf("fetchRouteLookup takes exactly one argument")
		}
		return map[string]interface{}{"identity": args[0]}, nil

	case "explainfileroute", "explain_file_route":
		if len(args) < 1 {
			return nil, fmt.Errorf("explainFileRoute requires identity argument")
		}
		if len(args) > 1 {
			return nil, fmt.Errorf("explainFileRoute takes exactly one argument")
		}
		return map[string]interface{}{"identity": args[0]}, nil

	case "explaindatagramsupport", "explain_datagram_support":
		if len(args) != 1 {
			return nil, fmt.Errorf("explainDatagramSupport requires exactly one identity")
		}
		return map[string]interface{}{"identity": args[0]}, nil

	case "setdatagrampeers", "set_datagram_peers":
		if len(args) != 2 {
			return nil, fmt.Errorf("setDatagramPeers requires <dtype> <identity[,identity...]|off>")
		}
		return map[string]interface{}{"dtype": args[0], "peers": args[1]}, nil

	// The two datagram read-only surfaces take the SAME positional shape as
	// each other, and one more argument than explainFileRoute: the last-hop
	// gate they answer for depends on dtype (§4.3), so a probe without it
	// would describe "some" datagram rather than the one about to be sent.
	//
	// The parser stays permissive about WHICH positions are filled: dtype is
	// mandatory, but that refusal belongs to the handler, where the reason can
	// be named instead of arriving as a parse failure the user cannot act on.
	// This only pins how many positions exist.
	case "datagramreachable", "datagram_reachable":
		if len(args) < 1 {
			return nil, fmt.Errorf("datagramReachable requires identity argument")
		}
		if len(args) > 2 {
			return nil, fmt.Errorf("datagramReachable takes at most two arguments: <identity> <dtype>")
		}
		return map[string]interface{}{
			"identity": args[0],
			"dtype":    stringArgOrDefault(args, 1, ""),
		}, nil

	case "explaindatagramroute", "explain_datagram_route":
		if len(args) < 1 {
			return nil, fmt.Errorf("explainDatagramRoute requires identity argument")
		}
		if len(args) > 3 {
			return nil, fmt.Errorf("explainDatagramRoute takes at most three arguments: <identity> <dtype> [route_policy]")
		}
		return map[string]interface{}{
			"identity":     args[0],
			"dtype":        stringArgOrDefault(args, 1, ""),
			"route_policy": stringArgOrDefault(args, 2, ""),
		}, nil

	// The binding commands lower downgrade protection one named endpoint at
	// a time, so the console never fills an endpoint in: a removal takes
	// exactly one, a dry run of a demotion at least one. The confirmation
	// and the list's filters go by key=value, where each is named.
	case "listendpointbindings":
		if len(args) > 0 {
			return nil, fmt.Errorf("listEndpointBindings takes key=value filters: identity=, endpoint=, after=, limit=")
		}
		return nil, nil

	case "removeendpointbinding":
		if len(args) != 1 {
			return nil, fmt.Errorf("removeEndpointBinding takes exactly one endpoint")
		}
		return map[string]interface{}{"endpoint": args[0]}, nil

	// A retry by hand names exactly one endpoint, like a removal: the
	// console never fills one in.
	case "listendpointdialdelays":
		if len(args) > 0 {
			return nil, fmt.Errorf("listEndpointDialDelays takes no arguments")
		}
		return nil, nil

	case "retryendpointdial":
		if len(args) != 1 {
			return nil, fmt.Errorf("retryEndpointDial takes exactly one endpoint")
		}
		return map[string]interface{}{"endpoint": args[0]}, nil

	case "demoteendpointbindings":
		if len(args) < 1 {
			return nil, fmt.Errorf("demoteEndpointBindings requires the endpoints to demote")
		}
		endpoints := make([]interface{}, 0, len(args))
		for _, endpoint := range args {
			endpoints = append(endpoints, endpoint)
		}
		return map[string]interface{}{"endpoints": endpoints}, nil
	}

	// Unknown command — pass through with no args, let CommandTable handle the error
	return nil, nil
}

func stringArgOrDefault(args []string, index int, fallback string) string {
	if len(args) <= index {
		return fallback
	}
	return args[index]
}
