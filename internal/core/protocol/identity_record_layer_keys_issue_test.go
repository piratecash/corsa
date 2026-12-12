package protocol

import (
	"errors"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// identity_record_layer_keys_issue_test.go pins how the owner ISSUES the
// layer_keys field: exactly the announcements it was given, in the element
// form every reader parses, and never a field a reader would take for
// damaged — a field the owner's own build would read as damaged must fail on
// the owner's machine, not quietly withhold the layer from every contact.

func issuedLayerKeysSpec(announcements ...domain.LayerKeyAnnouncement) IdentityRecordSpec {
	spec := defaultRecordSpec()
	spec.LayerKeys = announcements
	return spec
}

func TestIssuedLayerKeysReadBackAsAnnounced(t *testing.T) {
	owner := newTestRecordOwner(t)
	announcement := domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: 1, KID: testLayerKeyID("ek-1")}
	record := buildTestRecord(t, owner, issuedLayerKeysSpec(announcement))

	element := `"layer_keys":[{"kind":1,"gen":1,"kid":"` + announcement.KID.String() + `"}]`
	if !strings.Contains(string(record.Body), element) {
		t.Fatalf("issued body %s does not carry %s", record.Body, element)
	}
	body, err := VerifyIdentityRecord(record, testRecordNetwork, ownerPeerIdentity(t, owner))
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !body.LayerKeys.SameStatement(domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{announcement}, nil)) {
		t.Fatalf("read back %s, want the one announcement issued", body.LayerKeys.Presence())
	}
	best, ok := body.LayerKeys.ForKind(domain.LayerKindMLKEM768).BestSupported()
	if !ok || best != announcement {
		t.Fatalf("best = %+v (%v), want %+v", best, ok, announcement)
	}
}

// TestIssuedLayerKeysRefusesWhatAReaderWouldDamage: every announcement a
// reader would count as damage — an invalid element, a generation stated
// twice, a field over its cap — is an error at issue time.
func TestIssuedLayerKeysRefusesWhatAReaderWouldDamage(t *testing.T) {
	kid := testLayerKeyID("ek-1")
	valid := domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: 1, KID: kid}
	var oversized []domain.LayerKeyAnnouncement
	for gen := domain.LayerGeneration(1); gen <= 8; gen++ {
		oversized = append(oversized, domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: gen, KID: kid})
	}
	cases := map[string]struct {
		announcements []domain.LayerKeyAnnouncement
		want          error
	}{
		"zero kid":            {[]domain.LayerKeyAnnouncement{{Kind: domain.LayerKindMLKEM768, Gen: 1}}, ErrIdentityRecordMalformed},
		"classic kind":        {[]domain.LayerKeyAnnouncement{{Kind: domain.LayerKindClassic, Gen: 1, KID: kid}}, ErrIdentityRecordMalformed},
		"zero gen":            {[]domain.LayerKeyAnnouncement{{Kind: domain.LayerKindMLKEM768, KID: kid}}, ErrIdentityRecordMalformed},
		"generation twice":    {[]domain.LayerKeyAnnouncement{valid, valid}, ErrIdentityRecordMalformed},
		"field over its cap":  {oversized, ErrIdentityRecordTooLarge},
		"valid beside a zero": {[]domain.LayerKeyAnnouncement{valid, {Kind: domain.LayerKindMLKEM768, Gen: 2}}, ErrIdentityRecordMalformed},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			owner := newTestRecordOwner(t)
			if _, err := BuildSignedIdentityRecord(owner, issuedLayerKeysSpec(tc.announcements...)); !errors.Is(err, tc.want) {
				t.Fatalf("build = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestIssuedRecordWithLayerKeysFitsTheBodyCap: the largest record a node
// issues — dm with its box fields, eight dtype names of the maximal length,
// min_session, the largest issued_at and seq — still fits the body cap with
// the layer key of generation 1 announced, so publishing the field can never
// push an honest record over the cap every receiver enforces.
func TestIssuedRecordWithLayerKeysFitsTheBodyCap(t *testing.T) {
	owner := newTestRecordOwner(t)
	names := make([]domain.DType, 0, domain.MaxIdentityRecordDTypes)
	for i := range domain.MaxIdentityRecordDTypes {
		names = append(names, domain.DType(strings.Repeat("a", domain.MaxDTypeLen-1)+string(rune('a'+i))))
	}
	spec := issuedLayerKeysSpec(domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: 1, KID: testLayerKeyID("ek-1")})
	spec.DTypes = domain.ExplicitDTypes(names)
	spec.MinSession = domain.DeclaredMinSession(domain.SessionVersionSecure)
	spec.IssuedAt = ^uint64(0)
	spec.Seq = domain.IdentityRecordSeq(^uint64(0))

	record := buildTestRecord(t, owner, spec)
	encoded, err := record.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("largest issued record: body %d of %d bytes, envelope %d of %d bytes",
		len(record.Body), domain.MaxIdentityRecordBodyBytes, len(encoded), domain.MaxIdentityRecordBytes)
	if len(record.Body) > domain.MaxIdentityRecordBodyBytes || len(encoded) > domain.MaxIdentityRecordBytes {
		t.Fatal("the largest issued record does not fit the caps")
	}
	body, err := VerifyIdentityRecord(record, testRecordNetwork, ownerPeerIdentity(t, owner))
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if body.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() != domain.LayerKindKeysListed || body.DTypes.Len() != domain.MaxIdentityRecordDTypes {
		t.Fatalf("the largest record lost a field: layer_keys %s, %d dtypes", body.LayerKeys.Presence(), body.DTypes.Len())
	}
}
