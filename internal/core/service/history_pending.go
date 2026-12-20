package service

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// migratePendingBody imports a pre-33 mainnet queue entry. The queue is
// locally sealed, not a two-copy DM. Bind both opens to the same owner,
// recipient, ID, exact composition time and protection decision. Re-seal the
// original bytes so even fields this build does not know are preserved.
func migratePendingBody(id *identity.Identity, entry chatlog.Entry) (string, error) {
	if id == nil || entry.Sender != id.Address || entry.DeliveryStatus != domain.DeliveryStatusAwaitingKey ||
		!strings.HasPrefix(entry.Body, identity.PendingSealPrefix) {
		return "", identity.ErrPendingOpenFailed
	}
	decision, err := pendingDecisionOfRow(entry.Metadata)
	if err != nil {
		return "", identity.ErrPendingOpenFailed
	}
	if _, err := chatlog.SendWithoutLayerFromMetadata(entry.Metadata); err != nil {
		return "", identity.ErrPendingOpenFailed
	}
	created, err := time.Parse(time.RFC3339Nano, entry.CreatedAt)
	if err != nil {
		return "", identity.ErrPendingOpenFailed
	}
	row := identity.PendingMessage{
		Network: domain.LegacyMainnetID, Recipient: domain.PeerIdentityFromWire(entry.Recipient),
		ID: domain.MessageID(entry.ID), CreatedAt: created, Decision: decision,
	}
	raw, err := id.OpenPending(row, identity.SealedPending(entry.Body))
	if err != nil {
		return "", err
	}
	defer clear(raw)
	var text pendingDMText
	if json.Unmarshal(raw, &text) != nil || strings.TrimSpace(text.Body) == "" || !heldCommands[text.Command] ||
		(text.RequireLayer && text.WithoutLayer) {
		return "", identity.ErrPendingOpenFailed
	}
	row.Network = domain.MainnetID
	seal, err := id.SealPending(row, raw)
	if err != nil {
		return "", err
	}
	read, err := id.OpenPending(row, seal)
	defer clear(read)
	if err != nil || !bytes.Equal(raw, read) {
		return "", identity.ErrPendingOpenFailed
	}
	return mainnetPendingPrefix + strings.TrimPrefix(string(seal), identity.PendingSealPrefix), nil
}
