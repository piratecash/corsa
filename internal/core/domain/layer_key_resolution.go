package domain

import (
	"errors"
	"fmt"
	"time"
)

// layer_key_resolution.go is the vocabulary between the service that owns a
// contact's layer requirement and the node that can read the contact's
// verified identity record and fetch its layer key. The node keeps nothing
// of the requirement; it answers with what it found, and every part it may
// not have found says so in its type.

// ErrInvalidLayerKeyRequest marks a request for a layer key that could never
// name a key worth fetching.
var ErrInvalidLayerKeyRequest = errors.New("domain: invalid layer key request")

// VerifiedRecordView is a contact's verified identity record as the layer
// decision reads it: whose it is, its seq, its layer_keys statement, and
// where it came from.
type VerifiedRecordView struct {
	// Mainnet confirms the owner also signed this key record for protocol 32.
	Mainnet   bool
	Peer      PeerIdentity
	Seq       IdentityRecordSeq
	LayerKeys RecordLayerKeys
	// StoredAt is when this node accepted the record into its trust store.
	StoredAt time.Time
	// LiveAnswer is when the contact's own node answered with this record
	// live: get_identity with a checked target_proof, bound to one attempt,
	// a positive key reply inside an authenticated D4 session, or
	// push_identity over the contact's own session while the stored
	// record is still the pushed one. It is absent for a record from any
	// other holder: only a live answer without a kind is a negative signal
	// about it.
	LiveAnswer OptionalTime
}

// LayerKeyRequest names the layer key the service wants for one contact.
//
// Pinned is the key id the service has already pinned for the contact's
// best generation, when it has one. The node then fetches exactly that key,
// whatever the record it reads now announces: a generation's key never
// changes, so a record naming another id is a conflict the service counts,
// never a key to fetch.
type LayerKeyRequest struct {
	Network NetworkID
	Peer    PeerIdentity
	Kind    LayerKind
	Pinned  Optional[LayerKeyAnnouncement]
}

// NewLayerKeyRequest builds a validated request: a network, a contact, a
// kind that publishes keys, and a pin — when given — of that kind.
func NewLayerKeyRequest(network NetworkID, peer PeerIdentity, kind LayerKind, pinned Optional[LayerKeyAnnouncement]) (LayerKeyRequest, error) {
	if _, err := ParseNetworkID(string(network)); err != nil {
		return LayerKeyRequest{}, fmt.Errorf("%w: %w", ErrInvalidLayerKeyRequest, err)
	}
	switch {
	case peer.IsZero():
		return LayerKeyRequest{}, fmt.Errorf("%w: no contact identity", ErrInvalidLayerKeyRequest)
	case !kind.PublishesKeys():
		return LayerKeyRequest{}, fmt.Errorf("%w: %s publishes no layer key", ErrInvalidLayerKeyRequest, kind)
	}
	if announcement, present := pinned.Get(); present {
		if err := announcement.Validate(); err != nil {
			return LayerKeyRequest{}, fmt.Errorf("%w: pinned key: %w", ErrInvalidLayerKeyRequest, err)
		}
		if announcement.Kind != kind {
			return LayerKeyRequest{}, fmt.Errorf("%w: pinned key is of %s, not %s", ErrInvalidLayerKeyRequest, announcement.Kind, kind)
		}
	}
	return LayerKeyRequest{Network: network, Peer: peer, Kind: kind, Pinned: pinned}, nil
}

// LayerKeyResult is what one resolution of a contact's layer key found. The
// chain has two steps — the verified record, then the key named by it or by
// the pin — and either may be missing independently, so each is optional:
//
//   - a record and a key: both steps succeeded;
//   - a record without a key: the record was found, the key was not (the
//     call's error says why);
//   - a key without a record: the trust store holds no record any more, and
//     the key was fetched by the service's pin;
//   - neither: nothing is known about the contact's layer.
type LayerKeyResult struct {
	Record Optional[VerifiedRecordView]
	Key    Optional[LayerPublicKey]
}

// LiveAnswer is when the contact's own node answered live with the record,
// and is absent when there is no record or it did not come live.
func (r LayerKeyResult) LiveAnswer() OptionalTime {
	record, present := r.Record.Get()
	if !present {
		return OptionalTime{}
	}
	return record.LiveAnswer
}
