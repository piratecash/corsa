package node

import (
	"crypto/sha256"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Correlate retries with actual datagram handoffs. A conventional retry,
// including one restored from disk, is not evidence that datagrams failed.
// This bounded hint cannot change the retry schedule or cause another send.
// Protected by datagramChoices.mu. No message or request IDs are retained.
type datagramAttempts map[domain.DType]*recentDatagramAttempts

const maxDatagramAttempts = 4096

type recentDatagramAttempts struct {
	times map[[sha256.Size]byte]time.Time
	order [][sha256.Size]byte
	next  int
}

func datagramAttemptKey(peer domain.PeerIdentity, command, id string) [sha256.Size]byte {
	// Fixed-width address, fixed command vocabulary, opaque message ID or
	// canonical deletion request. Families have separate maps.
	return sha256.Sum256([]byte(string(peer[:]) + command + "\x00" + id))
}

func (s *Service) noteDatagramAttempt(peer domain.PeerIdentity, dtype domain.DType, command, id string) {
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.peers[dtype][peer]; !ok {
		return
	}
	if c.pending == nil {
		c.pending = make(datagramAttempts)
	}
	attempts := c.pending[dtype]
	if attempts == nil {
		attempts = &recentDatagramAttempts{times: make(map[[sha256.Size]byte]time.Time)}
		c.pending[dtype] = attempts
	}
	key := datagramAttemptKey(peer, command, id)
	if _, exists := attempts.times[key]; !exists {
		if len(attempts.order) < maxDatagramAttempts {
			attempts.order = append(attempts.order, key)
		} else {
			delete(attempts.times, attempts.order[attempts.next])
			attempts.order[attempts.next] = key
			attempts.next = (attempts.next + 1) % maxDatagramAttempts
		}
	}
	attempts.times[key] = time.Now()
}

func (s *Service) takeDatagramAttempt(peer domain.PeerIdentity, dtype domain.DType, command, id string) bool {
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	attempts := c.pending[dtype]
	if attempts == nil {
		return false
	}
	key := datagramAttemptKey(peer, command, id)
	sent := attempts.times[key]
	if sent.IsZero() {
		return false
	}
	attempts.times[key] = time.Time{}
	age := elapsedIncludingSuspend(time.Now(), sent)
	return age >= 0 && age < datagramSupportLifetime
}

func (s *Service) noteReceiptRetry(r protocol.DeliveryReceipt) {
	if r.NegotiatedSignature && r.Sender == s.identity.Address {
		peer := domain.PeerIdentityFromWire(r.Recipient)
		if s.takeDatagramAttempt(peer, domain.DTypeDeliveryReceipt, r.Status, string(r.MessageID)) {
			s.InvalidateDatagramSupport(peer, domain.DTypeDeliveryReceipt)
		}
	}
}

// NoteDeleteDatagramAck consumes the handoff after the router matches the
// peer and request. Even a transient application error proves delivery.
func (s *Service) NoteDeleteDatagramAck(peer domain.PeerIdentity, cmd domain.DMCommand, payload string) {
	s.takeDatagramAttempt(peer, domain.DTypeDMControl, string(cmd), payload)
}

// NoteDeleteDatagramRetry is called by the existing delete scheduler before
// its conventional retry, never for a first send or an outgoing ACK.
func (s *Service) NoteDeleteDatagramRetry(peer domain.PeerIdentity, cmd domain.DMCommand, payload string) {
	if s.takeDatagramAttempt(peer, domain.DTypeDMControl, string(cmd), payload) {
		s.InvalidateDatagramSupport(peer, domain.DTypeDMControl)
	}
}

// A local quota rejection or a missing route says nothing about the remote
// handler. An explicit type refusal or an uncertain write requires new proof.
func (s *Service) noteDatagramRefusal(peer domain.PeerIdentity, dtype domain.DType, outcome datagram.SendOutcome) {
	reason, rejected := outcome.Rejection()
	if outcome.Kind() == datagram.SendFailed || (rejected && reason == datagram.RejectionUnsupportedDType) {
		s.InvalidateDatagramSupport(peer, dtype)
	}
}
