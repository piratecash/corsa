//go:build interop

package node_test

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service"
)

// dm_protection_steps_interop_test.go runs the protection gate of this
// build — the production send path through the recipient's queue — against
// the two builds a contact may still run: the last release before the
// layer, and the build of the third rollout step, which publishes its layer
// key but seals everything it sends classic. Both run under the isolation
// of release_interop_test.go.

// heldStillFor is how long a held message is watched to stay held: long
// enough for the gate's lookup of a contact that cannot be reached to have
// been tried and failed more than once.
const heldStillFor = 10 * time.Second

// submit sends through the client's protection gate and returns the echo,
// without waiting for the message to leave.
func (n *gatedNode) submit(to domain.PeerIdentity, body string) *service.DirectMessage {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(n.t.Context(), 30*time.Second)
	defer cancel()
	sent, err := n.client.SendDirectMessage(ctx, to, domain.OutgoingDM{Body: body})
	if err != nil {
		n.t.Fatalf("send through the gate: %v", err)
	}
	return sent
}

// ownMessage is the author's row id as the conversation with peer shows it
// now; false while the conversation does not hold it.
func (n *gatedNode) ownMessage(peer domain.PeerIdentity, id string) (service.DirectMessage, bool) {
	n.t.Helper()
	history, err := n.client.FetchConversation(context.Background(), peer)
	if err != nil {
		return service.DirectMessage{}, false
	}
	for _, message := range history {
		if message.ID == id {
			return message, true
		}
	}
	return service.DirectMessage{}, false
}

// waitLeft waits until the row id has left the recipient's queue.
func (n *gatedNode) waitLeft(peer domain.PeerIdentity, id string) service.DirectMessage {
	n.t.Helper()
	var left service.DirectMessage
	node.WaitForConditionForInterop(n.t, 40*time.Second, "the message never left the queue", func() bool {
		var found bool
		left, found = n.ownMessage(peer, id)
		return found && left.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey)
	})
	return left
}

// requireHeldFor fails unless the row id stays in the recipient's queue,
// at its head, waiting for want, for the whole of heldStillFor.
func (n *gatedNode) requireHeldFor(peer domain.PeerIdentity, id string, want domain.LayerWaitReason) {
	n.t.Helper()
	deadline := time.Now().Add(heldStillFor)
	for time.Now().Before(deadline) {
		row, found := n.ownMessage(peer, id)
		if !found || row.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
			n.t.Fatalf("the held message left the queue: found=%v status %q", found, row.ReceiptStatus)
		}
		view, err := n.client.ContactProtection(context.Background(), peer)
		if err != nil {
			n.t.Fatalf("read the contact's protection: %v", err)
		}
		queued, held := view.Queued(domain.MessageID(id))
		if wait, waits := queued.Wait.Get(); !held || !waits || wait != want || !queued.WithoutLayerOffered {
			n.t.Fatalf("the head waits for %v (held %v, without the layer offered %v), want %s offered", queued.Wait, held, queued.WithoutLayerOffered, want)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// classicNote fails unless the author's row went classic for want.
func classicNote(t *testing.T, row service.DirectMessage, want domain.ClassicSendReason) {
	t.Helper()
	requireProtection(t, "the message as it left", row.Protection, false)
	if reason, noted := row.OwnNote.Send.WithoutLayer.Get(); !noted || reason != want {
		t.Fatalf("the message went classic for %v, want %s", row.OwnNote.Send.WithoutLayer, want)
	}
}

// waitStoredBody waits until the release stores ref and returns its envelope.
func waitStoredBody(t *testing.T, at *node.ReleasedNodeForInterop, ref domain.MessageRef, who string) string {
	t.Helper()
	var body string
	node.WaitForConditionForInterop(t, 30*time.Second, who+" did not store the message", func() bool {
		var held bool
		body, held = at.StoredBody(t, ref)
		return held
	})
	return body
}

// TestGatedClassicMarkSendsHeldMessageToReleasedRecipient: the release is
// not reachable when the message is written, so nothing says whether it has
// the layer and the message waits — with the author offered to send it
// without the layer, and nothing sent. The author's mark "classic until it
// has keys" sends it classic at once, noted as such; once the release comes
// up it stores an envelope a classic-only reader opens.
func TestGatedClassicMarkSendsHeldMessageToReleasedRecipient(t *testing.T) {
	for _, release := range node.LayeredDMReleasesForInterop(t) {
		t.Run(release.Version(), func(t *testing.T) {
			authorAddress := node.FreeAddressForInterop(t)
			old := release.Prepare(t)
			author := startGatedNode(t, gatedNodeConfig(t, authorAddress, old.Listen()))
			author.importContact(old.Identity())
			oldID := domain.PeerIdentityFromWire(old.Identity().Address)

			held := author.submit(oldID, gatedInteropBody)
			if outcome, told := held.SendOutcome.Get(); !told || outcome != domain.SendProtectionAwaitingKey {
				t.Fatalf("the send answered %v, want awaiting_key", held.SendOutcome)
			}
			author.requireHeldFor(oldID, held.ID, domain.LayerWaitLayerUnknown)

			if err := author.client.MarkContactClassicUntilKeys(t.Context(), oldID); err != nil {
				t.Fatalf("mark the contact: %v", err)
			}
			classicNote(t, author.waitLeft(oldID, held.ID), domain.ClassicContactMarked)

			old.Run(t, release, authorAddress)
			ref := domain.MessageRef{Topic: "dm", ID: held.ID, Sender: author.id.Address, Recipient: old.Identity().Address}
			body := waitStoredBody(t, old, ref, "the release")
			plain, err := directmsg.ClassicEnvelopeReader().DecryptForMessage(old.Identity(), ref, identity.PublicKeyBase64(author.id.PublicKey), body)
			if err != nil || plain.Body != gatedInteropBody {
				t.Fatalf("a classic-only reader cannot read what the release stored: %v", err)
			}
		})
	}
}

// requireLayeredReadBy fails unless body, the envelope stored by reader's
// node, is a profile-1 envelope reader's identity opens to want.
func requireLayeredReadBy(t *testing.T, network domain.NetworkID, reader *identity.Identity, ref domain.MessageRef, author *identity.Identity, body, want string) {
	t.Helper()
	layered, err := directmsg.NewEnvelopeReader(network)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := layered.OpenForMessage(reader, ref, identity.PublicKeyBase64(author.PublicKey), body)
	if err != nil || opened.Message == nil || opened.Message.Body != want {
		t.Fatalf("the stored envelope does not open under both layers: %v", err)
	}
	if profile, isLayered := opened.Protection.LayerProfile(); !isLayered || profile != domain.LayerProfile1 {
		t.Fatalf("the stored envelope is %s, want profile 1", opened.Protection)
	}
	if _, err := directmsg.ClassicEnvelopeReader().DecryptForMessage(reader, ref, identity.PublicKeyBase64(author.PublicKey), body); err == nil {
		t.Fatal("a classic-only reader opened a layered envelope")
	}
}

// TestGatedLayeredDMToStepThreeRecipient: the step-3 build announces its
// layer key and serves it over key_material, so the first message to it is
// resolved and sealed under both layers. The step-3 node admits it — its
// admission opens both layers and refuses what does not open — and signs
// its delivered using the old reference-only format, which must not settle the row.
func TestGatedLayeredDMToStepThreeRecipient(t *testing.T) {
	for _, build := range node.LayerStepThreeBuildsForInterop(t) {
		t.Run(build.Version(), func(t *testing.T) {
			authorAddress := node.FreeAddressForInterop(t)
			stepThree := build.Start(t, authorAddress)
			author := startGatedNode(t, gatedNodeConfig(t, authorAddress, stepThree.Listen()))
			author.importContact(stepThree.Identity())
			stepThreeID := domain.PeerIdentityFromWire(stepThree.Identity().Address)
			node.WaitForConditionForInterop(t, 40*time.Second, "the step-3 node never became reachable for the layer resolution", func() bool {
				return node.DatagramReachableForInterop(t, author.svc, stepThreeID, domain.DTypeGetIdentity) &&
					node.DatagramReachableForInterop(t, author.svc, stepThreeID, domain.DTypeKeyMaterial)
			})

			sent := author.send(stepThreeID)
			requireProtection(t, "the message as it left", sent.Protection, true)
			ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: author.id.Address, Recipient: stepThree.Identity().Address}
			body := waitStoredBody(t, stepThree, ref, "the step-3 node")
			requireLayeredReadBy(t, author.svc.LayerNetwork(), stepThree.Identity(), ref, author.id, body, gatedInteropBody)
			if row, found := author.ownMessage(stepThreeID, sent.ID); !found || row.ReceiptStatus == string(domain.DeliveryStatusDelivered) {
				t.Fatal("reference-only proof confirmed the layered message")
			}
			if stepThree.Logged(t, "layered_envelope_refused") {
				t.Fatal("the step-3 node refused the layered message")
			}
			view, err := author.client.ContactProtection(t.Context(), stepThreeID)
			if err != nil || !view.RequiredSince.Present() || !view.KeyVerified {
				t.Fatalf("the step-3 contact is not required with a verified key: %+v (%v)", view, err)
			}
		})
	}
}

// TestGatedClassicDMFromStepThreeSenderAndLayeredReply: the step-3 build
// seals what it sends classic — submitted to its node exactly as its
// application does, sealed with the classic dm-v1 seal that build uses —
// and this build reads it. The step-3 node's own record lists its layer
// key, so the reply of this build is held until the contact is resolved,
// the layer becomes required from that record, and the reply goes under
// both layers.
func TestGatedClassicDMFromStepThreeSenderAndLayeredReply(t *testing.T) {
	for _, build := range node.LayerStepThreeBuildsForInterop(t) {
		t.Run(build.Version(), func(t *testing.T) {
			recipientAddress := node.FreeAddressForInterop(t)
			stepThree := build.Start(t, recipientAddress)
			recipient := startGatedNode(t, gatedNodeConfig(t, recipientAddress, stepThree.Listen()))
			recipient.importContact(stepThree.Identity())
			stepThreeID := domain.PeerIdentityFromWire(stepThree.Identity().Address)
			node.WaitForConditionForInterop(t, 40*time.Second, "the step-3 node never became reachable", func() bool {
				return node.DatagramReachableForInterop(t, recipient.svc, stepThreeID, domain.DTypeGetIdentity) &&
					node.DatagramReachableForInterop(t, recipient.svc, stepThreeID, domain.DTypeKeyMaterial)
			})

			const classicBody = "sealed classic by the step-3 build"
			messageID, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			id := string(messageID)
			createdAt := time.Now().UTC().Truncate(time.Second)
			envelope, err := directmsg.EncryptForMessageWithSignedReceipts(stepThree.Identity(),
				domain.DMRecipient{Address: recipient.address(), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.id.BoxPublicKey)},
				domain.OutgoingDM{Body: classicBody, CreatedAt: domain.TimeOf(createdAt)}, "dm", id, true)
			if err != nil {
				t.Fatalf("seal the classic message: %v", err)
			}
			stepThree.SubmitOwnMessage(t, protocol.Frame{
				Topic: "dm", ID: id, Address: stepThree.Identity().Address, Recipient: recipient.id.Address,
				Flag: string(protocol.MessageFlagAnyDelete), CreatedAt: createdAt.Format(time.RFC3339), Body: envelope,
			})
			received := recipient.conversationWith(stepThreeID, "the recipient")
			if received.ID != id || received.Body != classicBody {
				t.Fatalf("the recipient read %+v", received)
			}
			requireProtection(t, "the classic message from the step-3 build", received.Protection, false)

			reply := recipient.submit(stepThreeID, gatedInteropBody)
			left := recipient.waitLeft(stepThreeID, reply.ID)
			requireProtection(t, "the reply as it left", left.Protection, true)
			view, err := recipient.client.ContactProtection(t.Context(), stepThreeID)
			if err != nil || !view.RequiredSince.Present() || !view.KeyVerified {
				t.Fatalf("the step-3 contact is not required with a verified key after the reply: %+v (%v)", view, err)
			}
			ref := domain.MessageRef{Topic: "dm", ID: reply.ID, Sender: recipient.id.Address, Recipient: stepThree.Identity().Address}
			body := waitStoredBody(t, stepThree, ref, "the step-3 node")
			requireLayeredReadBy(t, recipient.svc.LayerNetwork(), stepThree.Identity(), ref, recipient.id, body, gatedInteropBody)
		})
	}
}

// TestGatedSendAfterStepThreeContactRolledBackToRelease is the contact's
// rollback (docs/protocol/layered-encryption.md, "Terminal status"): it ran
// the step-3 build — its layer is required and its key pinned after the
// first message, which it stored — and then went back to the release on
// the same identity and data directory. A second message went under both
// layers while it was down and is still sent. The release issues its own
// record, with a higher seq and no layer key, and pushes it over its own
// session to the author: a live answer without the layer, above the seq the
// requirement was set at. The author concludes the downgrade from it at
// once: both outstanding messages settle unreadable_by_recipient because
// step 3 cannot sign an envelope-bound receipt. The next message is held,
// with sending without the layer offered.
func TestGatedSendAfterStepThreeContactRolledBackToRelease(t *testing.T) {
	builds := node.LayerStepThreeBuildsForInterop(t)
	releases := node.LayeredDMReleasesForInterop(t)
	for _, build := range builds {
		for _, release := range releases {
			t.Run(build.Version()+"_to_"+release.Version(), func(t *testing.T) {
				authorAddress := node.FreeAddressForInterop(t)
				contact := build.Prepare(t)
				contact.Run(t, build, authorAddress)
				author := startGatedNode(t, gatedNodeConfig(t, authorAddress, contact.Listen()))
				author.importContact(contact.Identity())
				contactID := domain.PeerIdentityFromWire(contact.Identity().Address)
				network := author.svc.LayerNetwork()
				node.WaitForConditionForInterop(t, 40*time.Second, "the step-3 contact never became reachable", func() bool {
					return node.DatagramReachableForInterop(t, author.svc, contactID, domain.DTypeGetIdentity)
				})
				first := author.send(contactID)
				requireProtection(t, "the first message", first.Protection, true)
				waitStoredBody(t, contact, domain.MessageRef{Topic: "dm", ID: first.ID, Sender: author.id.Address, Recipient: contactID.String()}, "the step-3 contact")
				before, held := author.svc.VerifiedRecord(network, contactID)
				if !held || before.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() != domain.LayerKindKeysListed {
					t.Fatalf("the step-3 contact's record does not list its layer key: held %v", held)
				}

				contact.Stop(t)
				second := author.submit(contactID, "while the contact is down")
				left := author.waitLeft(contactID, second.ID)
				requireProtection(t, "the message sent while the contact is down", left.Protection, true)
				// The store keeps it sent; the window shows a sent message no
				// sink confirmed yet as queued.
				if left.ReceiptStatus != string(domain.DeliveryStatusSent) && left.ReceiptStatus != service.MessageStatusQueued {
					t.Fatalf("the message sent while the contact is down is %s, want sent", left.ReceiptStatus)
				}

				contact.Run(t, release, authorAddress)
				node.WaitForConditionForInterop(t, 40*time.Second, "the rolled-back contact's own record never reached the author live", func() bool {
					after, held := author.svc.VerifiedRecord(network, contactID)
					return held && after.Seq > before.Seq && after.LiveAnswer.Valid() &&
						after.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() == domain.LayerKindKeysNone
				})
				settled := author.waitStatus(contactID, second.ID, domain.DeliveryStatusUndeliverable)
				if reason, noted := settled.OwnNote.Undeliverable.Get(); !noted || reason != domain.UndeliverableUnreadableByRecipient {
					t.Fatalf("the message sent before the rollback settled for %v, want unreadable_by_recipient", settled.OwnNote.Undeliverable)
				}
				firstSettled := author.waitStatus(contactID, first.ID, domain.DeliveryStatusUndeliverable)
				if reason, ok := firstSettled.OwnNote.Undeliverable.Get(); !ok || reason != domain.UndeliverableUnreadableByRecipient {
					t.Fatalf("step-3 message settled for %v", reason)
				}

				third := author.submit(contactID, "after the rollback")
				if outcome, told := third.SendOutcome.Get(); !told || outcome != domain.SendProtectionAwaitingKey {
					t.Fatalf("the message after the rollback was answered %v, want awaiting_key", third.SendOutcome)
				}
				author.requireHeldFor(contactID, third.ID, domain.LayerWaitContactDowngraded)
			})
		}
	}
}

// waitStatus waits until the author's row id has want and returns it.
func (n *gatedNode) waitStatus(peer domain.PeerIdentity, id string, want domain.DeliveryStatus) service.DirectMessage {
	n.t.Helper()
	var row service.DirectMessage
	node.WaitForConditionForInterop(n.t, 40*time.Second, "the message never became "+string(want), func() bool {
		var found bool
		row, found = n.ownMessage(peer, id)
		return found && row.ReceiptStatus == string(want)
	})
	return row
}
