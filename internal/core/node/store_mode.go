package node

// StoreMode says which write MessageStore.StoreMessage is asked for. It is a
// type rather than a bool because there are three answers and the third one
// must never be guessed: a replacement overwrites a row, so a store that
// took "outgoing" for it would insert a second copy of the message.
type StoreMode uint8

const (
	// StoreModeIncoming stores a message another identity authored.
	StoreModeIncoming StoreMode = iota + 1
	// StoreModeOwnOutgoing inserts a message this identity authored.
	StoreModeOwnOutgoing
	// StoreModeOwnReplacement puts the sealed envelope of this identity's
	// pending message into the row that waited for it, in place. It never
	// inserts: without that row the answer is StoreDiscarded.
	StoreModeOwnReplacement
)

var storeModeText = map[StoreMode]string{
	StoreModeIncoming:       "incoming",
	StoreModeOwnOutgoing:    "own_outgoing",
	StoreModeOwnReplacement: "own_replacement",
}

// String returns the text form, or "unset" for a value that is not a mode.
func (m StoreMode) String() string {
	if text, ok := storeModeText[m]; ok {
		return text
	}
	return "unset"
}

// messageStoreModeFor decides the mode of the store call for msg. The
// replacement mode needs both the replacement origin — set only by
// SubmitOwnReplacement — and a local hand-over (no ingress peer): the same
// envelope echoed back by the network is an ordinary own message and must
// never overwrite a pending row.
func messageStoreModeFor(msg incomingMessage, ownAuthored bool) StoreMode {
	switch {
	case !ownAuthored:
		return StoreModeIncoming
	case msg.origin == messageOriginLocalReplacement && msg.Via == "":
		return StoreModeOwnReplacement
	default:
		return StoreModeOwnOutgoing
	}
}
