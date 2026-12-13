package service

import (
	"sync"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
)

// ConversationCache holds the decrypted messages for the currently active
// conversation. Messages are loaded from SQLite once when switching peers,
// then updated incrementally via LocalChangeEvent (new messages appended,
// receipt statuses updated in-place).
type ConversationCache struct {
	mu          sync.RWMutex
	peerAddress domain.PeerIdentity
	messages    []DirectMessage
	index       map[string]int // length-framed full MessageRef → slice index
}

func NewConversationCache() *ConversationCache {
	return &ConversationCache{
		index: make(map[string]int),
	}
}

// Load installs a snapshot read from SQLite, RECONCILED against what is
// already in the cache.
//
// It is not a replace, and the difference is the whole point of this
// function. The read takes seconds; the live event stream keeps writing
// here while it runs. So the snapshot is not "the truth" and the cache is
// not "the truth" — each is authoritative about different things, and
// three rounds of review found three separate ways a wholesale replace
// loses:
//
//   - a status that moved forward during the read (queued → sent, or a
//     receipt) was rolled back;
//   - the exact DeliveredAt from a real receipt was replaced by the
//     snapshot's synthetic one at the same status;
//   - a message stored during the read — including one the user had just
//     sent — vanished from the open conversation.
//
// The rule, stated once, in the order the reconcile applies it:
//
//   - a different conversation carries nothing over: same id, other peer,
//     different message;
//   - a message in both takes the live status only where a receipt could
//     have moved the snapshot's status there (receiptViewStep), so neither
//     a stale nor an unknown live status overwrites a pending or terminal
//     one; at the same place the real DeliveredAt wins over a synthetic
//     one — the same comparison UpdateStatus makes, for the same reason;
//   - a message in both keeps the snapshot's protection and own note when
//     the snapshot has them, and the live ones otherwise (mergeProtection);
//   - a message the snapshot does not carry is kept only if the read
//     COULD NOT HAVE SEEN IT: no row yet, or a row that appeared after the
//     read began. Anything else the read covered and did not return has
//     been deleted, and resurrecting it would be worse than losing it.
//
// authoritativeUpTo is that boundary: the highest Seq the CALLER knew
// before it started reading. It cannot be derived from the snapshot —
// deleting the newest rows and storing new ones both leave the snapshot
// short, and only the caller's own before-picture separates them. A fresh
// load (a different conversation, or an empty cache) reconciles nothing,
// so 0 is the right value there and the argument is ignored.
func (c *ConversationCache) Load(peerAddress domain.PeerIdentity, messages []DirectMessage, authoritativeUpTo int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	loaded := make([]DirectMessage, len(messages))
	copy(loaded, messages)
	if c.peerAddress == peerAddress && len(c.messages) > 0 {
		loaded = reconcileWithLive(c.messages, c.index, loaded, authoritativeUpTo)
	}

	c.peerAddress = peerAddress
	c.messages = loaded
	c.index = make(map[string]int, len(loaded))
	for i := range c.messages {
		c.index[directMessageRef(c.messages[i]).Key()] = i
	}
}

// reconcileWithLive merges what the live stream has already applied into
// the snapshot the read returned. See Load for the rule.
func reconcileWithLive(prior []DirectMessage, priorIndex map[string]int, loaded []DirectMessage, authoritativeUpTo int64) []DirectMessage {
	inSnapshot := make(map[string]struct{}, len(loaded))
	for i := range loaded {
		inSnapshot[directMessageRef(loaded[i]).Key()] = struct{}{}
	}

	for i := range loaded {
		at, known := priorIndex[directMessageRef(loaded[i]).Key()]
		if !known || at >= len(prior) {
			continue
		}
		mergeDeliveryState(&loaded[i], prior[at])
		mergeProtection(&loaded[i], prior[at])
	}

	// Messages the read could not have seen: stored after its snapshot was
	// taken, or not yet stored at all.
	for i := range prior {
		if _, carried := inSnapshot[directMessageRef(prior[i]).Key()]; carried {
			continue
		}
		if prior[i].Seq != 0 && prior[i].Seq <= authoritativeUpTo {
			// Inside the range the read is authoritative about, and
			// absent from it: the row is gone.
			continue
		}
		loaded = append(loaded, prior[i])
	}
	return loaded
}

// mergeDeliveryState carries the live answer into the loaded one when the
// live answer is further along.
func mergeDeliveryState(into *DirectMessage, live DirectMessage) {
	switch receiptViewStep(into.ReceiptStatus, live.ReceiptStatus) {
	case viewStatusAdvances:
		into.ReceiptStatus = live.ReceiptStatus
		if live.DeliveredAt.Valid() {
			into.DeliveredAt = live.DeliveredAt
			into.DeliveredAtFromReceipt = live.DeliveredAtFromReceipt
		}
		return
	case viewStatusRefused:
		return
	}
	// Same place, two timestamps of different KINDS. decryptDirectMessagesWithOpener
	// synthesises DeliveredAt from the message's own creation time when the
	// row carries no receipt, and that value is on the SENDER's clock while
	// a real receipt time is on the RECIPIENT's — so "the later one" is not
	// an answer: a sender running fast makes the synthetic one look newer.
	// The only real receipt time available wins, whichever is larger.
	if live.DeliveredAtFromReceipt && !into.DeliveredAtFromReceipt && live.DeliveredAt.Valid() {
		into.DeliveredAt = live.DeliveredAt
		into.DeliveredAtFromReceipt = true
		return
	}
	// Two REAL receipt times are on the same clock — the recipient's — so
	// here later does mean newer, and a second receipt that arrived during
	// the read must not be rolled back by the snapshot's first one.
	if live.DeliveredAtFromReceipt && into.DeliveredAtFromReceipt &&
		live.DeliveredAt.Valid() && (!into.DeliveredAt.Valid() || into.DeliveredAt.Time().Before(live.DeliveredAt.Time())) {
		into.DeliveredAt = live.DeliveredAt
	}
}

// mergeProtection keeps the live answer only where the reload has none. The
// reload read the stored envelope itself, so a determined answer from it
// outranks the live copy — which may be a send echo stating what the sender
// meant to seal — but a reload that could not determine the protection must
// not take away what the live copy already knew.
//
// The own note follows the same rule part by part: the stored note is
// written after the send and the verdict, so a read that raced them may
// not carry it yet.
func mergeProtection(into *DirectMessage, live DirectMessage) {
	if into.OwnNote.Send.Empty() {
		into.OwnNote.Send = live.OwnNote.Send
	}
	if !into.OwnNote.Undeliverable.Present() {
		into.OwnNote.Undeliverable = live.OwnNote.Undeliverable
	}
	if into.Protection.Determined() {
		return
	}
	into.Protection = live.Protection
}

// HighestSeq is the newest row this cache knows about, and the boundary a
// caller passes to Load after a read: everything at or below it the read
// was in a position to see.
func (c *ConversationCache) HighestSeq() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var highest int64
	for i := range c.messages {
		if c.messages[i].Seq > highest {
			highest = c.messages[i].Seq
		}
	}
	return highest
}

func (c *ConversationCache) PeerAddress() domain.PeerIdentity {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.peerAddress
}

func (c *ConversationCache) Messages() []DirectMessage {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.messages) == 0 {
		return nil
	}
	out := make([]DirectMessage, len(c.messages))
	copy(out, c.messages)
	return out
}

func (c *ConversationCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.messages)
}

// cacheAppend is what AppendForPeer did with a message.
type cacheAppend int

const (
	// cacheAppendRefused: the cache belongs to another conversation.
	cacheAppendRefused cacheAppend = iota + 1
	// cacheAppendPlaced: the message is new here and was placed.
	cacheAppendPlaced
	// cacheAppendAlreadyHeld: the cache belongs to peer and already held the
	// message — a reload brought it in first.
	cacheAppendAlreadyHeld
)

// AppendForPeer places msg only if the cache still belongs to peer, and
// reports what it did. The pair has to be atomic: checking the owner and
// appending in two acquisitions leaves a window in which the cache is loaded
// for someone else, and the message is spliced into their thread.
//
// "Already held" is told apart from "placed" because the caller acts on a
// new message — it meets the reader, it may get a receipt — and doing that
// for one a reload already brought in does it twice.
func (c *ConversationCache) AppendForPeer(peer domain.PeerIdentity, msg DirectMessage) cacheAppend {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.peerAddress != peer {
		return cacheAppendRefused
	}
	if _, exists := c.index[directMessageRef(msg).Key()]; exists {
		return cacheAppendAlreadyHeld
	}
	c.placeLocked(msg)
	return cacheAppendPlaced
}

// AppendMessage ensures idempotency by message ID: only unique messages are
// stored. Returns true if the message was new, false if it was a duplicate.
func (c *ConversationCache) AppendMessage(msg DirectMessage) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.index[directMessageRef(msg).Key()]; exists {
		return false
	}

	c.placeLocked(msg)
	return true
}

// placeLocked puts msg at its arrival position and repairs the index.
// Caller MUST hold c.mu for writing and MUST have established that the id is
// not already present.
//
// The position is the message's Seq — the chatlog row's sequence — and not
// the moment this call happened, because those two are not the same order.
// A row is written to SQLite outside the lock and announced after it, the
// send path applies its own echo from a third goroutine, and the bus between
// them is asynchronous; so two messages stored in one order can perfectly
// well be handed to this cache in the other. Appending blind made the open
// conversation disagree with the same conversation after a reload, which is
// the whole defect this ordering exists to remove.
//
// The scan walks back from the end rather than binary-searching: it is the
// tail that a new message belongs to virtually always, so the ordinary case
// costs one comparison, and the loop stops on the first thing it cannot order
// rather than assuming a sorted slice it does not have.
//
// Seq zero means "the store could not be asked", not "oldest". Such a message
// goes to the end — the only position that claims nothing — and it also stops
// a later message from moving past it: its own place is arrival and nothing
// else, so ordering anything against it would be inventing an answer.
func (c *ConversationCache) placeLocked(msg DirectMessage) {
	at := len(c.messages)
	if msg.Seq != 0 {
		for at > 0 {
			prev := c.messages[at-1].Seq
			if prev == 0 || prev <= msg.Seq {
				break
			}
			at--
		}
	}

	c.messages = append(c.messages, DirectMessage{})
	copy(c.messages[at+1:], c.messages[at:])
	c.messages[at] = msg

	for i := at; i < len(c.messages); i++ {
		c.index[directMessageRef(c.messages[i]).Key()] = i
	}
}

// UpdateStatus enforces forward-only transitions (sent→delivered→seen) to maintain
// monotonic delivery status progression. Returns true if updated, false otherwise.
//
// fromReceipt says whether deliveredAt came from the recipient's receipt
// rather than being synthesised from the message's own creation time. It
// is recorded on the message because a LATER reload has to choose between
// this value and the one the snapshot carries, and those two are on
// different clocks — see mergeDeliveryState. Without it every live receipt
// looked synthetic to that choice, which made the distinction useless
// exactly on the path that produces real ones.
func (c *ConversationCache) UpdateStatus(messageID, status string, deliveredAt domain.OptionalTime, fromReceipt bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.uniqueIndexLocked(messageID)
	if !exists {
		return false
	}
	return c.updateStatusLocked(idx, status, deliveredAt, fromReceipt)
}

func (c *ConversationCache) UpdateStatusRef(ref domain.MessageRef, status string, deliveredAt domain.OptionalTime, fromReceipt bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.index[ref.Key()]
	if !exists {
		return false
	}
	return c.updateStatusLocked(idx, status, deliveredAt, fromReceipt)
}

func (c *ConversationCache) updateStatusLocked(idx int, status string, deliveredAt domain.OptionalTime, fromReceipt bool) bool {
	msg := &c.messages[idx]

	step := receiptViewStep(msg.ReceiptStatus, status)
	if step == viewStatusRefused {
		return false
	}

	if step == viewStatusSamePlace {
		// Same status — allow updating DeliveredAt if the incoming value is
		// a real (valid, non-zero) timestamp. This covers the common case
		// where decryptDirectMessagesWithOpener() synthesized DeliveredAt from the
		// message Timestamp on restart and a real receipt arrives later
		// with the same status — the synthetic value gets replaced by the
		// actual receipt time.
		if !deliveredAt.Valid() || deliveredAt.Time().IsZero() {
			return false
		}
		msg.DeliveredAt = deliveredAt
		msg.DeliveredAtFromReceipt = fromReceipt
		return true
	}

	msg.ReceiptStatus = status
	msg.DeliveredAtFromReceipt = fromReceipt
	if deliveredAt.Valid() {
		msg.DeliveredAt = deliveredAt
	}
	return true
}

// ReplacePendingRef shows the in-place replacement of a pending message:
// the bubble that awaited its recipient's key takes the status the send
// reported, what it was sealed under and what the send noted about that.
// It is the only way out of awaiting_key in the cache — a receipt never
// moves a pending message (receiptViewStep) — and it moves nothing else.
func (c *ConversationCache) ReplacePendingRef(ref domain.MessageRef, echo DirectMessage) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.index[ref.Key()]
	if !exists || c.messages[idx].ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		return false
	}
	c.messages[idx].ReceiptStatus = echo.ReceiptStatus
	if echo.Protection.Determined() {
		c.messages[idx].Protection = echo.Protection
	}
	c.messages[idx].OwnNote.Send = echo.OwnNote.Send
	return true
}

// SettleUndeliverableRef shows a terminal verdict about one message, when
// the transition table allows it from what the bubble shows: a pending or
// sent message may be settled, a confirmed one never is. A status the view
// shows before the wire (queued and the like) stands where sent stands.
func (c *ConversationCache) SettleUndeliverableRef(ref domain.MessageRef, reason domain.UndeliverableReason) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.index[ref.Key()]
	if !exists {
		return false
	}
	shown := c.messages[idx].ReceiptStatus
	if place, known := viewStatusPlaces[shown]; known && place == viewStatusBeforeWire {
		shown = string(domain.DeliveryStatusSent)
	}
	if !domain.DeliveryTransitionAllowed(domain.DeliveryStateOf(domain.DeliveryStatus(shown)),
		domain.UndeliverableDeliveryState(reason), domain.DeliveryOpSettleUndeliverable) {
		return false
	}
	c.messages[idx].ReceiptStatus = string(domain.DeliveryStatusUndeliverable)
	c.messages[idx].OwnNote.Undeliverable = domain.Some(reason)
	return true
}

// ShowsUndeliverableRef reports whether the bubble of ref shows a terminal
// verdict.
func (c *ConversationCache) ShowsUndeliverableRef(ref domain.MessageRef) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.index[ref.Key()]
	return exists && c.messages[idx].ReceiptStatus == string(domain.DeliveryStatusUndeliverable)
}

// RemoveMessage drops the message with the given ID from the cache,
// keeping the index for the remaining messages contiguous. Returns
// true when the cache held the message and it was removed; false when
// the ID was not present (idempotent caller path).
//
// Used by the message_delete handlers in DMRouter — after chatlog has
// already removed the row, the live conversation cache must drop it
// too so the deleted bubble disappears from the UI without waiting
// for a conversation reload.
func (c *ConversationCache) RemoveMessage(messageID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	idx, exists := c.uniqueIndexLocked(messageID)
	if !exists {
		return false
	}

	return c.removeIndexLocked(idx)
}

func (c *ConversationCache) RemoveMessageRef(ref domain.MessageRef) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, exists := c.index[ref.Key()]
	if !exists {
		return false
	}
	return c.removeIndexLocked(idx)
}

func (c *ConversationCache) removeIndexLocked(idx int) bool {
	key := directMessageRef(c.messages[idx]).Key()
	c.messages = append(c.messages[:idx], c.messages[idx+1:]...)
	delete(c.index, key)
	// Compact the index — every entry whose stored offset was beyond
	// the removed slot must shift down by one.
	for id, offset := range c.index {
		if offset > idx {
			c.index[id] = offset - 1
		}
	}
	return true
}

// Evict clears the cache if it currently holds the given identity's conversation.
func (c *ConversationCache) Evict(identity domain.PeerIdentity) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peerAddress == identity {
		c.peerAddress = domain.PeerIdentity{}
		c.messages = nil
		c.index = make(map[string]int)
	}
}

func (c *ConversationCache) MatchesPeer(peerAddress domain.PeerIdentity) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.peerAddress == peerAddress
}

func (c *ConversationCache) HasMessage(messageID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, exists := c.uniqueIndexLocked(messageID)
	return exists
}

// uniqueIndexLocked is the legacy ID-only resolver. Opposite directions may
// share a wire id even in one conversation; such an id must not mutate either.
func (c *ConversationCache) uniqueIndexLocked(id string) (int, bool) {
	index, count := 0, 0
	for i := range c.messages {
		if c.messages[i].ID == id {
			index = i
			count++
		}
	}
	return index, count == 1
}

// MessageByRef returns a copy of the message ref names, if the cache holds
// it.
func (c *ConversationCache) MessageByRef(ref domain.MessageRef) (DirectMessage, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, exists := c.index[ref.Key()]
	if !exists {
		return DirectMessage{}, false
	}
	return c.messages[idx], true
}

func (c *ConversationCache) ResolveMessageID(id string) (domain.MessageRef, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var ref domain.MessageRef
	count := 0
	for _, message := range c.messages {
		if message.ID == id {
			ref = directMessageRef(message)
			count++
		}
	}
	if count > 1 {
		return domain.MessageRef{}, false, chatlog.ErrAmbiguousMessage
	}
	return ref, count == 1, nil
}

func (c *ConversationCache) HasMessageRef(ref domain.MessageRef) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, exists := c.index[ref.Key()]
	return exists
}
