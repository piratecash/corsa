package node

import (
	"github.com/piratecash/corsa/internal/core/connauth"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// legacyWelcomeCorrect recognizes a self-consistent version claim for
// historical endpoint diagnostics. It does not grant session authority.
func legacyWelcomeCorrect(frame protocol.Frame) bool {
	return frame.Type == "welcome" && frame.Version > 0 && frame.Network == domain.MainnetID &&
		connauth.HasIdentityFields(frame) &&
		identity.VerifyBoxKeyBinding(frame.Address, frame.PubKey, frame.BoxKey, frame.BoxSig) == nil
}
