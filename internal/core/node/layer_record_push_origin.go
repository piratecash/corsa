package node

import (
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// layer_record_push_origin.go keeps where the current record of a contact
// came from when the contact pushed it itself: push_identity over the
// contact's own session is the contact's live answer
// (docs/protocol/layered-encryption.md, "Contact layer requirement"), and
// the trust store, which keeps the record, does not keep its origin.
// VerifiedRecord states the moment of that push as the record's live answer
// while the stored record is still the pushed one; a record that reached the
// store by any other route states none.
//
// Ownership: mu guards byRecord. It is a leaf lock held for one map
// operation; nothing is called under it. The map is bounded by
// maxSessionIdentityRecords entries and by sessionIdentityRecordTTL, the
// same bounds as the session-peer records it describes.

// ownSessionPush is the seq of the record a contact pushed and the moment
// the push was taken.
type ownSessionPush struct {
	seq domain.IdentityRecordSeq
	at  time.Time
}

// ownSessionPushes is the origin of the records contacts pushed themselves.
type ownSessionPushes struct {
	mu       sync.Mutex
	byRecord map[trustRecordKey]ownSessionPush
}

func newOwnSessionPushes() *ownSessionPushes {
	return &ownSessionPushes{byRecord: make(map[trustRecordKey]ownSessionPush)}
}

// note records that peer pushed its record of seq over its own session at
// at. Entries older than the session-record TTL are dropped first, and the
// oldest entry makes room when the map is full. A nil receiver — a Service
// built as a struct literal in a test — remembers nothing.
func (p *ownSessionPushes) note(network domain.NetworkID, peer domain.PeerIdentity, seq domain.IdentityRecordSeq, at time.Time) {
	if p == nil {
		return
	}
	key := trustRecordKey{network: network.String(), address: peer.String()}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropExpiredLocked(at)
	if _, present := p.byRecord[key]; !present && len(p.byRecord) >= maxSessionIdentityRecords {
		p.dropOldestLocked()
	}
	p.byRecord[key] = ownSessionPush{seq: seq, at: at}
}

// answeredAt returns when peer pushed its record of seq itself; false when
// the last push of peer was another record, or there was none.
func (p *ownSessionPushes) answeredAt(network domain.NetworkID, peer domain.PeerIdentity, seq domain.IdentityRecordSeq) (time.Time, bool) {
	if p == nil {
		return time.Time{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	push, found := p.byRecord[trustRecordKey{network: network.String(), address: peer.String()}]
	if !found || push.seq != seq {
		return time.Time{}, false
	}
	return push.at, true
}

// dropExpiredLocked drops the pushes older than the session-record TTL at
// now. p.mu must be held.
func (p *ownSessionPushes) dropExpiredLocked(now time.Time) {
	for key, push := range p.byRecord {
		if now.Sub(push.at) > sessionIdentityRecordTTL {
			delete(p.byRecord, key)
		}
	}
}

// dropOldestLocked drops the push taken first. p.mu must be held.
func (p *ownSessionPushes) dropOldestLocked() {
	var oldest trustRecordKey
	var oldestAt time.Time
	first := true
	for key, push := range p.byRecord {
		if first || push.at.Before(oldestAt) {
			oldest, oldestAt, first = key, push.at, false
		}
	}
	delete(p.byRecord, oldest)
}
