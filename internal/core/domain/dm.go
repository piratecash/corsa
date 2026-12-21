package domain

import "regexp"

// DTypeDM carries a signed dm-v1 data envelope to its final recipient.
const DTypeDM DType = "dm"

// MaxRelayMessageBodyBytes is the legacy relay limit on the encoded body.
const MaxRelayMessageBodyBytes = 64 * 1024

// messageIDPattern matches a strict UUID v4 string:
//   - 8-4-4-4-12 lowercase hex digits separated by dashes
//   - version nibble (position 15) must be '4'
//   - variant nibble (position 20) must be '8', '9', 'a', or 'b'
//
// This matches the output of protocol.NewMessageID() which sets
// data[6] = (data[6] & 0x0f) | 0x40  and  data[8] = (data[8] & 0x3f) | 0x80.
var messageIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// MessageIDMaxLen is the fixed length of a valid MessageID (UUID v4 = 36 chars).
const MessageIDMaxLen = 36

// MessageID is a UUID v4 identifying a single message in the system.
// Defined in domain (not protocol) so it can be used by value types
// without pulling in the wire-format package.
type MessageID string

// IsValid returns true if the MessageID matches UUID v4 format.
// Empty string is considered invalid — use IsValidOrEmpty for optional fields.
func (id MessageID) IsValid() bool {
	return len(id) == MessageIDMaxLen && messageIDPattern.MatchString(string(id))
}

// IsValidOrEmpty returns true if the MessageID is either empty or valid UUID v4.
// Use for optional fields like ReplyTo.
func (id MessageID) IsValidOrEmpty() bool {
	return id == "" || id.IsValid()
}

// DMRecipient holds the public parameters needed to encrypt a message
// for a peer. Separating these into a typed struct prevents accidental
// swaps between address and box key at call sites.
type DMRecipient struct {
	Address      PeerIdentity
	BoxKeyBase64 string
}

// OutgoingDM is the plaintext content to encrypt and send as a direct message.
// New fields (reactions, forwarding, etc.) are added here without changing
// function signatures across the call chain.
//
// For file_announce DMs: Command is set to DMCommandFileAnnounce and
// CommandData holds the JSON-encoded FileAnnouncePayload. Body contains
// either a user-provided caption or FileDMBodySentinel.
//
// For control DMs (DMCommand.IsControl() == true): Body is empty and
// the message travels on a dedicated wire topic that bypasses chatlog
// persistence. Use the dedicated send path (see service.DMCrypto.
// SendControlMessage) — submitting a control DM through the regular
// SendDirectMessage path would persist it like a data DM.
type OutgoingDM struct {
	Body    string
	ReplyTo MessageID
	// RetryOf marks a §4.10 recovery re-send: the id of the original
	// message this envelope replaces. Travels INSIDE the encrypted part.
	RetryOf MessageID
	// Deprecated: new DM v1 messages always require signed receipts from capable peers.
	RequireSignedReceipts bool
	// PresetID, when set, is used as the outgoing message id instead of a
	// freshly minted one. Recovery re-sends pre-mint the id so the durable
	// resend intent can name the replacement BEFORE the send exists —
	// reconciliation after a crash then checks one known row instead of
	// searching. Empty for every ordinary send.
	PresetID MessageID
	// CreatedAt is the moment sealed into both copies, the same one the
	// frame around them carries. Every seal requires it and none reads a
	// clock of its own, so the time the recipient sees is the one the send
	// path decided, whichever seal it took. The send path stamps it right
	// before sealing.
	CreatedAt OptionalTime
	// RequireLayer forbids sealing the message without the post-quantum
	// layer, whatever the contact's stored state allows: it re-sends a
	// message that went out under the layer, and such a message is never
	// sent again classic. Local only, not part of the wire message.
	RequireLayer bool
	// WithoutLayer is the author's explicit choice to seal this message
	// without the post-quantum layer: the one-off action on a message that
	// waits for its recipient's key, or the resend of one its recipient
	// could not read. Only prefer_layered honours it — under
	// require_layered it is refused — and it is never set by anything but
	// that choice. Local only, not part of the wire message.
	WithoutLayer bool
	Command      DMCommand // e.g. DMCommandFileAnnounce; empty for regular DMs
	CommandData  string    // JSON-encoded payload (e.g. FileAnnouncePayload); empty for regular DMs
	// FromComposer marks a send originated by the desktop composer (not RPC).
	// UI-only, NOT part of the wire message: the router uses it to route a
	// failed send's text back to the composer (PendingActions.ComposerRestore)
	// and to avoid accumulating restores for RPC sends in headless runtimes.
	FromComposer bool
	// ComposerEpoch is the desktop composer's per-peer forget-epoch captured at
	// send time. UI-only, NOT part of the wire message: the router echoes it
	// verbatim into ComposerRestore.Epoch on failure so the UI can drop a stale
	// restore whose conversation was deleted while the send was in flight
	// (instead of resurrecting the removed contact). Zero for RPC sends.
	ComposerEpoch uint64
}
