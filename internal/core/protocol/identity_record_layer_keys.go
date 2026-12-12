package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"

	"github.com/piratecash/corsa/internal/core/domain"
)

// identity_record_layer_keys.go reads the layer_keys field of a record body
// (docs/protocol/identity-lookup.md, "layer_keys"):
//
//	"layer_keys": [ { "kind": 1, "gen": 1, "kid": "<43 chars base64url>" } ]
//
// The field is read element by element and never fails the record. The
// body-wide rules — duplicate keys, nesting depth, the body cap — have
// already been applied by ParseIdentityRecordBody; this file adds only what
// is specific to the field. Every outcome is an explicit state of
// domain.RecordLayerKeys, because "damaged" must not read as "no keys": the
// first lets a sender wait, the second would let it fall back to the
// classic layer.

// recordLayerKeysField reads the optional field.
//
//   - absent → absent;
//   - larger than MaxRecordLayerKeysFieldBytes, not a list, or holding an
//     element whose kind cannot be read → damaged as a whole, because such
//     an element could be about any kind;
//   - otherwise each element is read on its own (recordLayerKeyElement).
func recordLayerKeysField(fields map[string]json.RawMessage) domain.RecordLayerKeys {
	raw, present := fields["layer_keys"]
	if !present {
		return domain.AbsentRecordLayerKeys()
	}
	if len(raw) > domain.MaxRecordLayerKeysFieldBytes {
		return domain.DamagedRecordLayerKeys()
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return domain.DamagedRecordLayerKeys()
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(trimmed, &elements); err != nil {
		return domain.DamagedRecordLayerKeys()
	}
	var listed []domain.LayerKeyAnnouncement
	var damaged []domain.LayerKind
	for _, element := range elements {
		reading := recordLayerKeyElement(element)
		switch reading.verdict {
		case layerKeyElementListed:
			listed = append(listed, reading.announcement)
		case layerKeyElementDamagedKind:
			damaged = append(damaged, reading.announcement.Kind)
		case layerKeyElementSkipped:
		default:
			return domain.DamagedRecordLayerKeys()
		}
	}
	return domain.DeclaredRecordLayerKeys(listed, damaged)
}

// layerKeyElementVerdict is what one element contributes to the field.
type layerKeyElementVerdict uint8

const (
	// layerKeyElementUnattributable is the zero value on purpose: an element
	// nobody classified damages the whole field.
	layerKeyElementUnattributable layerKeyElementVerdict = iota
	// layerKeyElementListed — a readable announcement of a served kind.
	layerKeyElementListed
	// layerKeyElementDamagedKind — the kind is readable, the rest is not.
	layerKeyElementDamagedKind
	// layerKeyElementSkipped — a kind this build does not read keys of.
	layerKeyElementSkipped
)

// layerKeyElementReading is one element as read. announcement.Kind is set
// for every verdict but unattributable.
type layerKeyElementReading struct {
	announcement domain.LayerKeyAnnouncement
	verdict      layerKeyElementVerdict
}

// recordLayerKeyElement reads one element. Its unknown fields are ignored —
// the element grows additively, like the body. A kind that is a byte but
// publishes no key here (unregistered, or the classic kind) is skipped, so a
// newer owner can list kinds this build does not know.
func recordLayerKeyElement(raw json.RawMessage) layerKeyElementReading {
	unattributable := layerKeyElementReading{verdict: layerKeyElementUnattributable}
	fields, err := decodeJSONObject("layer_keys element", raw)
	if err != nil {
		return unattributable
	}
	kindNumber, err := recordUint64Field(fields, "kind")
	if err != nil || kindNumber > math.MaxUint8 {
		return unattributable
	}
	kind := domain.LayerKind(kindNumber)
	if !kind.PublishesKeys() {
		return layerKeyElementReading{verdict: layerKeyElementSkipped, announcement: domain.LayerKeyAnnouncement{Kind: kind}}
	}
	damaged := layerKeyElementReading{verdict: layerKeyElementDamagedKind, announcement: domain.LayerKeyAnnouncement{Kind: kind}}
	gen, err := recordUint64Field(fields, "gen")
	if err != nil {
		return damaged
	}
	kidText, err := recordStringField(fields, "kid")
	if err != nil {
		return damaged
	}
	kid, err := domain.ParseLayerKeyID(kidText)
	if err != nil {
		return damaged
	}
	announcement, err := domain.NewLayerKeyAnnouncement(kind, domain.LayerGeneration(gen), kid)
	if err != nil {
		return damaged
	}
	return layerKeyElementReading{verdict: layerKeyElementListed, announcement: announcement}
}

// recordLayerKeyWire is one issued element of layer_keys. The field order is
// the one the field is documented in.
type recordLayerKeyWire struct {
	Kind uint8  `json:"kind"`
	Gen  uint64 `json:"gen"`
	KID  string `json:"kid"`
}

// issuedLayerKeySlot is the (kind, gen) a record may state one key for.
type issuedLayerKeySlot struct {
	kind domain.LayerKind
	gen  domain.LayerGeneration
}

// issuedLayerKeysField renders the owner's announcements for the wire: nil
// for none, so the field is left out. An announcement that a reader would
// count as damage — one that does not validate, a generation stated twice, a
// field over MaxRecordLayerKeysFieldBytes — is refused here, because a
// reader would not merely skip it: a damaged kind makes every sender wait.
func issuedLayerKeysField(announcements []domain.LayerKeyAnnouncement) ([]recordLayerKeyWire, error) {
	if len(announcements) == 0 {
		return nil, nil
	}
	issued := make(map[issuedLayerKeySlot]struct{}, len(announcements))
	field := make([]recordLayerKeyWire, 0, len(announcements))
	for _, announcement := range announcements {
		if err := announcement.Validate(); err != nil {
			return nil, fmt.Errorf("%w: layer_keys: %w", ErrIdentityRecordMalformed, err)
		}
		slot := issuedLayerKeySlot{kind: announcement.Kind, gen: announcement.Gen}
		if _, twice := issued[slot]; twice {
			return nil, fmt.Errorf("%w: layer_keys: kind %s generation %d stated twice",
				ErrIdentityRecordMalformed, announcement.Kind, uint64(announcement.Gen))
		}
		issued[slot] = struct{}{}
		field = append(field, recordLayerKeyWire{Kind: uint8(announcement.Kind), Gen: uint64(announcement.Gen), KID: announcement.KID.String()})
	}
	encoded, err := json.Marshal(field)
	if err != nil {
		return nil, fmt.Errorf("marshal layer_keys: %w", err)
	}
	if len(encoded) > domain.MaxRecordLayerKeysFieldBytes {
		return nil, fmt.Errorf("%w: layer_keys %d bytes exceeds %d",
			ErrIdentityRecordTooLarge, len(encoded), domain.MaxRecordLayerKeysFieldBytes)
	}
	return field, nil
}
