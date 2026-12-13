package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// dm_crypto_raw.go keeps the raw frame commands of the RPC (sendMessage,
// importMessage) within the contact layer requirement. Those commands hand
// a ready envelope to the node and bypass the gate that seals every other
// own message, so without this check an envelope the gate would never have
// sealed — classic, to a contact the post-quantum layer is required for —
// reaches the node through the back door.

// admitRawOwnEnvelope refuses an envelope of this identity to a contact the
// layer is required for unless it verifies as this identity's and carries
// the outer layer. Anything else is not this check's: a message of another
// sender is not sealed by this identity, and a contact without a required
// kind may be sent classic.
//
// It fails closed: an envelope that cannot be inspected is refused, since
// "not known to be layered" is what the requirement forbids.
func (d *DMCrypto) admitRawOwnEnvelope(ctx context.Context, ref domain.MessageRef, body string) error {
	ref = ref.TrimWireSpace()
	body = strings.TrimSpace(body)
	if ref.Topic != "dm" || ref.Sender != d.id.Address {
		return nil
	}
	if d.protection == nil {
		return ErrDMProtectionUnavailable
	}
	err := d.protection.refuseClassicOnly(ctx, domain.PeerIdentityFromWire(ref.Recipient))
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrClassicRefusedForRequiredLayer) {
		return err
	}
	inspection, inspectErr := directmsg.InspectEnvelope(d.id.Address, identity.PublicKeyBase64(d.id.PublicKey), ref.Recipient, body)
	if inspectErr != nil {
		return fmt.Errorf("%w: the envelope of message %s does not verify as layered: %w", ErrClassicRefusedForRequiredLayer, logID(ref.ID), inspectErr)
	}
	if _, layered := inspection.Protection.LayerProfile(); !layered {
		return fmt.Errorf("%w: message %s is %s", ErrClassicRefusedForRequiredLayer, logID(ref.ID), inspection.Protection)
	}
	return nil
}
