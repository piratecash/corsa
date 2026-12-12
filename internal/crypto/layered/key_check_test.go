package layered

import (
	"bytes"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// TestCheckRecipientKeyMatchesSeal: a key passes CheckRecipientKey exactly
// when Seal can seal to it, so a key accepted from the network is never one
// the sender later refuses.
func TestCheckRecipientKeyMatchesSeal(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	good := recipientKey(t, bob)
	notOnCurve := bytes.Repeat([]byte{0xff}, len(good.EK))
	cases := map[string]struct {
		key  domain.LayerPublicKey
		want error
	}{
		"derived key":   {good, nil},
		"kid mismatch":  {domain.LayerPublicKey{Kind: good.Kind, Gen: good.Gen, EK: good.EK, KID: domain.LayerKeyIDOf([]byte("x"))}, ErrLayerKeyInvalid},
		"classic kind":  {domain.LayerPublicKey{Kind: domain.LayerKindClassic, Gen: 1, EK: good.EK, KID: good.KID}, ErrLayerKeyInvalid},
		"gen above max": {domain.LayerPublicKey{Kind: good.Kind, Gen: domain.MaxSupportedLayerGen + 1, EK: good.EK, KID: good.KID}, ErrLayerKeyInvalid},
		"short ek":      {domain.LayerPublicKey{Kind: good.Kind, Gen: 1, EK: good.EK[:100], KID: domain.LayerKeyIDOf(good.EK[:100])}, ErrLayerKeyInvalid},
		"non-canonical": {domain.LayerPublicKey{Kind: good.Kind, Gen: 1, EK: notOnCurve, KID: domain.LayerKeyIDOf(notOnCurve)}, ErrLayerKeyInvalid},
		"empty":         {domain.LayerPublicKey{}, ErrLayerKeyInvalid},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := CheckRecipientKey(tc.key)
			if !errors.Is(err, tc.want) {
				t.Fatalf("CheckRecipientKey = %v, want %v", err, tc.want)
			}
			_, sealErr := Seal(binding, tc.key, []byte("inner"))
			if (err == nil) != (sealErr == nil) {
				t.Fatalf("CheckRecipientKey = %v but Seal = %v", err, sealErr)
			}
		})
	}
}
