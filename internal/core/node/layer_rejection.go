package node

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layer_rejection.go is the bookkeeping of the final refusals of layered
// envelopes on the node they were addressed to: which envelopes it already
// refused (so a repeat is not counted or logged as a new refusal) and how
// many layer_rejected notices it may send to their authors.

const (
	// rejectedEnvelopeTTL is how long a refused envelope is remembered. A
	// repeat after it is classified and counted again, which costs one
	// classification; the bound is what keeps an author that never stops
	// from growing the set.
	rejectedEnvelopeTTL = 24 * time.Hour
	// maxRejectedEnvelopes bounds the set; the oldest entry leaves first.
	maxRejectedEnvelopes = 4096
	// maxLayerRejectionAuthors bounds the per-author buckets.
	maxLayerRejectionAuthors = 1024
	// layerRejectionRenotice is how soon the same message id of a refused
	// envelope may be told again: its author may have missed the notice
	// and keeps re-sending, and answering every re-send would make this
	// node a reflector of the author's own retries.
	layerRejectionRenotice = 10 * time.Minute
	// maxNoticedIDsPerEnvelope bounds the message ids remembered per
	// envelope; the oldest leaves first, and an id that left may be told
	// again — so the bound limits memory, never who is told.
	maxNoticedIDsPerEnvelope = 4
	// maxLayerRejectedSendsInFlight bounds the notice jobs running at once.
	// The budget bounds how fast they start; this bounds how many a send
	// path that stops returning can hold. A notice over it is dropped
	// without waiting and without spending budget.
	maxLayerRejectedSendsInFlight = 4
)

var (
	// layerRejectionAuthorPolicy: two notices at once, then one a minute
	// per author. It pays for the first notice of each envelope only, so
	// it bounds how many distinct envelopes of one author are answered.
	layerRejectionAuthorPolicy = tokenBucketPolicy{burst: 2, refillPerSecond: 1.0 / 60}
	// layerRejectionGlobalPolicy caps every notice this node sends, over
	// all authors and all envelopes.
	layerRejectionGlobalPolicy = tokenBucketPolicy{burst: 20, refillPerSecond: 1.0 / 6}
)

// envelopeRefusal is one final refusal: the envelope, named by its
// fingerprint, and the message id of the frame that carried it. Only the
// fingerprint is signed by the author; the id is whatever the frame said.
type envelopeRefusal struct {
	fingerprint domain.EnvelopeFingerprint
	messageID   domain.MessageID
}

type noticedMessage struct {
	messageID domain.MessageID
	noticedAt time.Time
}

// refusedEnvelope is what this node remembers about one refused envelope:
// when it was first refused and which message ids it has been told about.
type refusedEnvelope struct {
	fingerprint domain.EnvelopeFingerprint
	refusedAt   time.Time
	noticed     []noticedMessage
}

// everNoticed reports whether the author was told about this envelope
// under any id.
func (e *refusedEnvelope) everNoticed() bool {
	return len(e.noticed) > 0
}

// noticedRecently reports whether messageID was told within
// layerRejectionRenotice.
func (e *refusedEnvelope) noticedRecently(messageID domain.MessageID, now time.Time) bool {
	for _, noticed := range e.noticed {
		if noticed.messageID == messageID {
			return now.Sub(noticed.noticedAt) < layerRejectionRenotice
		}
	}
	return false
}

// noteNotice records that messageID was told now, replacing its earlier
// entry; past maxNoticedIDsPerEnvelope the oldest entry leaves.
func (e *refusedEnvelope) noteNotice(messageID domain.MessageID, now time.Time) {
	kept := e.noticed[:0]
	for _, noticed := range e.noticed {
		if noticed.messageID != messageID {
			kept = append(kept, noticed)
		}
	}
	e.noticed = append(kept, noticedMessage{messageID: messageID, noticedAt: now})
	if len(e.noticed) > maxNoticedIDsPerEnvelope {
		e.noticed = e.noticed[len(e.noticed)-maxNoticedIDsPerEnvelope:]
	}
}

// rejectedEnvelopes is a bounded set of refused envelopes keyed by their
// fingerprint, in the order they were first refused. The message id is not
// part of the key: it is not signed, so keying by it let one envelope
// replayed under fresh ids pass for as many refusals. Not synchronised:
// layerRejections owns it.
type rejectedEnvelopes struct {
	order *list.List
	index map[domain.EnvelopeFingerprint]*list.Element
}

func newRejectedEnvelopes() rejectedEnvelopes {
	return rejectedEnvelopes{order: list.New(), index: make(map[domain.EnvelopeFingerprint]*list.Element)}
}

// remember returns the record of the envelope and whether this refusal is
// a new one: not remembered, or remembered for longer than
// rejectedEnvelopeTTL. Expired entries are dropped from the head first, so
// an expired envelope is recorded again as new.
func (r *rejectedEnvelopes) remember(fingerprint domain.EnvelopeFingerprint, now time.Time) (*refusedEnvelope, bool) {
	for head := r.order.Front(); head != nil; head = r.order.Front() {
		envelope := head.Value.(*refusedEnvelope)
		if now.Sub(envelope.refusedAt) < rejectedEnvelopeTTL {
			break
		}
		r.order.Remove(head)
		delete(r.index, envelope.fingerprint)
	}
	if element, known := r.index[fingerprint]; known {
		return element.Value.(*refusedEnvelope), false
	}
	envelope := &refusedEnvelope{fingerprint: fingerprint, refusedAt: now}
	r.index[fingerprint] = r.order.PushBack(envelope)
	if r.order.Len() > maxRejectedEnvelopes {
		oldest := r.order.Front()
		r.order.Remove(oldest)
		delete(r.index, oldest.Value.(*refusedEnvelope).fingerprint)
	}
	return envelope, true
}

// layerRejectionBudget is the send budget of layer_rejected: a bucket per
// author and one shared by all. Not synchronised: layerRejections owns it.
type layerRejectionBudget struct {
	authors cappedTokenBuckets[domain.PeerIdentity]
	shared  tokenBucket
}

func newLayerRejectionBudget(now time.Time) layerRejectionBudget {
	return layerRejectionBudget{
		authors: newCappedTokenBuckets[domain.PeerIdentity](layerRejectionAuthorPolicy, maxLayerRejectionAuthors),
		shared:  tokenBucket{tokens: layerRejectionGlobalPolicy.burst, lastRefill: now},
	}
}

// takeFirstNotice spends the first notice about an envelope: one token
// from author's bucket and one from the shared bucket, or nothing when
// either is empty.
func (b *layerRejectionBudget) takeFirstNotice(author domain.PeerIdentity, now time.Time) bool {
	bucket, ok := b.authors.bucket(author, now)
	if !ok {
		return false
	}
	b.shared.refill(layerRejectionGlobalPolicy, now)
	if bucket.tokens < 1 || b.shared.tokens < 1 {
		return false
	}
	bucket.tokens--
	b.shared.tokens--
	return true
}

// takeLaterNotice spends a later notice about an envelope already told
// once — under another id, or the same id after layerRejectionRenotice —
// from the shared bucket alone. The author's bucket is left alone because
// whoever holds the envelope can replay it under any id: charging the
// author would let that replayer silence the author's other envelopes.
func (b *layerRejectionBudget) takeLaterNotice(now time.Time) bool {
	b.shared.refill(layerRejectionGlobalPolicy, now)
	if b.shared.tokens < 1 {
		return false
	}
	b.shared.tokens--
	return true
}

// layerRejections is the recipient node's memory of refused layered
// envelopes and its budget of layer_rejected notices.
//
// mu is a leaf: nothing is called under it except the clock, a pure time
// source, and no domain mutex is taken under it or held around it.
type layerRejections struct {
	mu      sync.Mutex
	clock   func() time.Time
	refused rejectedEnvelopes
	budget  layerRejectionBudget
	// sendsInFlight counts the notice jobs running. It is an atomic, not
	// state under mu, because a slot is held for the whole send — far
	// longer than mu may be — and neither taking nor returning a slot ever
	// waits.
	sendsInFlight atomic.Int32
}

func newLayerRejections(clock func() time.Time) *layerRejections {
	return &layerRejections{clock: clock, refused: newRejectedEnvelopes(), budget: newLayerRejectionBudget(clock())}
}

// tryTakeSendSlot takes a slot for one notice job without waiting.
func (l *layerRejections) tryTakeSendSlot() bool {
	for {
		held := l.sendsInFlight.Load()
		if held >= maxLayerRejectedSendsInFlight {
			return false
		}
		if l.sendsInFlight.CompareAndSwap(held, held+1) {
			return true
		}
	}
}

// releaseSendSlot returns a slot taken by tryTakeSendSlot.
func (l *layerRejections) releaseSendSlot() {
	l.sendsInFlight.Add(-1)
}

// rememberRefusal notes one final refusal of the envelope and reports
// whether it is a new one: a repeat, under any message id, is not.
func (l *layerRejections) rememberRefusal(fingerprint domain.EnvelopeFingerprint) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, newRefusal := l.refused.remember(fingerprint, l.clock())
	return newRefusal
}

// grantNotice decides whether author may be told about refusal now and,
// when it may, records the notice as given. The caller asks only once the
// notice can actually be built, so a refusal nobody can be told about
// spends nothing.
//
// Every message id an envelope arrives under is told once per
// layerRejectionRenotice, because the author accepts a notice only under
// the id it sent and this node cannot tell that id from a replayed one.
// The author's bucket pays only for the envelope's first notice; later ones
// come from the shared bucket. So replays under foreign ids neither drain
// the author's budget nor hold back the genuine id — only the shared cap
// every notice is under can.
func (l *layerRejections) grantNotice(author domain.PeerIdentity, refusal envelopeRefusal) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	envelope, _ := l.refused.remember(refusal.fingerprint, now)
	var granted bool
	switch {
	case envelope.noticedRecently(refusal.messageID, now):
		return false
	case envelope.everNoticed():
		granted = l.budget.takeLaterNotice(now)
	default:
		granted = l.budget.takeFirstNotice(author, now)
	}
	if granted {
		envelope.noteNotice(refusal.messageID, now)
	}
	return granted
}

// controlDMSubmitter hands a control DM this node authored to its send path
// and returns the path's reply frame.
type controlDMSubmitter interface {
	submitControlDM(frame protocol.Frame) protocol.Frame
}

// nodeControlDMSubmitter is the production path: the same local
// send_control_message handling every own control DM goes through.
type nodeControlDMSubmitter struct {
	svc *Service
}

// The Service lifecycle is the owner of this work: every control DM the node
// authors is sent from a background job (goBackgroundOp), which outlives the
// receive path that decided to send it.
func (n nodeControlDMSubmitter) submitControlDM(frame protocol.Frame) protocol.Frame {
	return n.svc.storeMessageFrame(n.svc.runCtx, frame)
}
