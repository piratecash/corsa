package node

import (
	"context"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// relayReceiptProbeWait bounds the receipts question: it is asked while a
// message is being sent, and the send does not wait longer for it.
const relayReceiptProbeWait = 750 * time.Millisecond

// ProveRelaySignedReceipts asks the final recipient once over the current
// datagram route. A proof applies only to this send and the recipient box key
// it will use. The question waits at most relayReceiptProbeWait.
func (s *Service) ProveRelaySignedReceipts(ctx context.Context, to domain.PeerIdentity, boxKey string) bool {
	if s.dhtPrimary() || to.IsZero() || boxKey == "" {
		return false
	}
	_, err := s.askTargetProof(ctx, targetProofQuestion{
		purpose:  targetProofSignedReceipts,
		target:   to,
		required: []string{domain.LookupRequirementSignedDirectReceipts},
		admits:   admitsSignedReceiptsTo(boxKey),
		wait:     relayReceiptProbeWait,
	})
	return err == nil
}

// admitsSignedReceiptsTo is the condition of the receipts question: the
// recipient accepts direct messages, under exactly the box key the message
// will be sealed to.
func admitsSignedReceiptsTo(boxKey string) func(protocol.IdentityRecordBody) bool {
	return func(body protocol.IdentityRecordBody) bool {
		return body.DM && string(body.BoxKey) == boxKey
	}
}
