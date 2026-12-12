//go:build interop

package node

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layer_keys_interop_test.go checks the own record of a publishing build
// against the last release that predates the layer_keys field: the release
// must take the record over push_identity on a session it keeps, store it
// verbatim, and carry a lookup answer with it to a third node unchanged — the
// whole layer key exchange relies on old nodes never touching a body they do
// not understand. The release runs under the isolation of
// release_interop_test.go and is the one layered_dm_interop_test.go pins.

// TestLayerKeysRecordThroughReleasedNode: a publishing node's record reaches
// the release over push_identity on the session they share; the release
// merges it, keeps the session, and writes the body and signature to its
// trust store byte for byte. A third node of this build, whose only peer is
// the release, resolves the publisher through it and holds the same bytes,
// signed, with the same layer key announced.
func TestLayerKeysRecordThroughReleasedNode(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			publisherAddress := freeAddress(t)
			old := startReleasedNode(t, fuse, release, publisherAddress)
			publisherID, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			// The release persists the record of a contact only; importing
			// the publisher first is what puts its copy on disk to compare.
			importContactIntoReleasedNode(t, old, publisherID)

			publisher := startNodeBehindRelease(t, old, publisherAddress, publisherID)
			asker := startNodeBehindRelease(t, old, freeAddress(t), nil)
			publisherPeer := domain.PeerIdentityFromWire(publisher.Address())
			record, body := publisher.SelfIdentityRecord()
			requireAnnouncesOwnLayerKey(t, body, publisher.identity, domain.NetworkID(networkName))

			waitForConditionMsg(t, 40*time.Second, "the release never merged the publisher's push_identity", func() bool {
				return releasedNodeLogged(t, old, "push_identity_merged", publisherPeer.String())
			})
			stored := waitForReleasedNodeRecord(t, old, publisherPeer)
			if stored.Version != record.Version || !bytes.Equal(stored.Body, record.Body) || !bytes.Equal(stored.Sig, record.Sig) {
				t.Fatalf("the release stored a record other than the one pushed:\n pushed %s\n stored %s", record.Body, stored.Body)
			}

			waitForConditionMsg(t, 40*time.Second, "the asker never routed to the publisher through the release", func() bool {
				return datagramReachableNow(t, asker, publisherPeer, domain.DTypeGetIdentity)
			})
			if _, err := asker.identityResolver.StartResolution(publisherPeer, identityIntentReason{Type: identityIntentReasonUIChat}); err != nil {
				t.Fatalf("start resolution: %v", err)
			}
			var held protocol.SignedIdentityRecord
			waitForConditionMsg(t, 30*time.Second, "the asker never obtained the publisher's record through the release", func() bool {
				var ok bool
				held, _, ok = asker.trust.recordFor(domain.NetworkID(networkName), publisherPeer)
				return ok
			})
			if !bytes.Equal(held.Body, record.Body) || !bytes.Equal(held.Sig, record.Sig) {
				t.Fatalf("the record crossed the release changed:\n issued %s\n held   %s", record.Body, held.Body)
			}
			verified, err := protocol.VerifyIdentityRecord(held, domain.NetworkID(networkName), publisherPeer)
			if err != nil {
				t.Fatalf("the record held by the asker does not verify: %v", err)
			}
			requireAnnouncesOwnLayerKey(t, verified, publisher.identity, domain.NetworkID(networkName))

			for _, refusal := range []string{"push_identity_session_closed", "push_identity_record_invalid", "push_identity_record_key_refused"} {
				if releasedNodeLogged(t, old, refusal, "") {
					t.Fatalf("the release logged %s for a record with layer_keys", refusal)
				}
			}
		})
	}
}

// TestLayerKeysRecordAcrossReleasedRelay: two nodes of this build whose only
// peer is the release. The author resolves the recipient's record through the
// release, reads the announced layer key from it, fetches that key over
// key_material and delivers a profile-1 message under it with its signed
// receipts — the step-3 path end to end, with the release in the middle of
// every hop.
func TestLayerKeysRecordAcrossReleasedRelay(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			recipient, author := startLayeredDMNodesBehindRelease(t, fuse, release)
			recipientID := domain.PeerIdentityFromWire(recipient.svc.Address())
			issued, _ := recipient.svc.SelfIdentityRecord()

			if _, err := author.svc.identityResolver.StartResolution(recipientID, identityIntentReason{Type: identityIntentReasonUIChat}); err != nil {
				t.Fatalf("start resolution: %v", err)
			}
			var held protocol.SignedIdentityRecord
			var body protocol.IdentityRecordBody
			waitForConditionMsg(t, 30*time.Second, "the author never obtained the recipient's record through the release", func() bool {
				var ok bool
				held, body, ok = author.svc.trust.recordFor(domain.NetworkID(networkName), recipientID)
				return ok
			})
			if !bytes.Equal(held.Body, issued.Body) || !bytes.Equal(held.Sig, issued.Sig) {
				t.Fatalf("the record crossed the release changed:\n issued %s\n held   %s", issued.Body, held.Body)
			}
			requireAnnouncesOwnLayerKey(t, body, recipient.id, domain.NetworkID(networkName))
			announced, _ := body.LayerKeys.ForKind(domain.LayerKindMLKEM768).BestSupported()

			importRecipientContact(t, author.svc, recipient.svc)
			key := fetchAnnouncedLayerKey(t, author.svc, recipient.svc, announced)
			ref := deliverLayeredDMUnder(t, author, recipient, key)
			assertNoDirectContact(t, author.svc, recipientID, "after the layered DM and its receipts")
			requireLayeredHistoryAfterRestart(t, author, ref)
		})
	}
}

// startNodeBehindRelease starts a node of this build on listen, with the
// release as its only peer and the datagram plane on. A nil id generates
// one.
func startNodeBehindRelease(t *testing.T, old *releasedNode, listen string, id *identity.Identity) *Service {
	t.Helper()
	if id == nil {
		var err error
		if id, err = identity.Generate(); err != nil {
			t.Fatal(err)
		}
	}
	cfg := restartableNodeConfigOn(t.TempDir(), listen)
	cfg.BootstrapPeers = []string{string(old.listen)}
	cfg.ConnectOnly = string(old.listen)
	cfg.EnableDatagramV1 = true
	svc, stop := startTestNodeAs(t, cfg, id, nil)
	t.Cleanup(stop)
	return svc
}

// importContactIntoReleasedNode adds id to the release's contacts over its
// RPC, with the keys id's record will carry.
func importContactIntoReleasedNode(t *testing.T, old *releasedNode, id *identity.Identity) {
	t.Helper()
	raw, err := old.rpc("importContacts", map[string]any{"contacts": []map[string]string{{
		"address": id.Address,
		"pubkey":  identity.PublicKeyBase64(id.PublicKey),
		"boxkey":  identity.BoxPublicKeyBase64(id.BoxPublicKey),
		"boxsig":  identity.SignBoxKeyBinding(id),
	}}})
	if err != nil {
		t.Fatalf("import the publisher into the release: %v", err)
	}
	var reply protocol.Frame
	if err := json.Unmarshal(raw, &reply); err != nil || reply.Type != "contacts_imported" {
		t.Fatalf("import the publisher into the release: %s (%v)", raw, err)
	}
}

// releasedNodeLogged reports whether a line of the release's stdout carries
// event and, when given, also names subject.
func releasedNodeLogged(t *testing.T, old *releasedNode, event, subject string) bool {
	t.Helper()
	for _, line := range strings.Split(string(ansiEscape.ReplaceAll(old.stdout(t), nil)), "\n") {
		if strings.Contains(line, event) && strings.Contains(line, subject) {
			return true
		}
	}
	return false
}

// releasedTrustFile is the part of the release's trust store this test
// reads: its signed record rows, as the release wrote them.
type releasedTrustFile struct {
	Records []struct {
		Network string `json:"network"`
		Address string `json:"address"`
		Body    string `json:"body"`
		Sig     string `json:"sig"`
		V       int    `json:"v"`
	} `json:"records"`
}

// waitForReleasedNodeRecord waits until the release's trust store on disk
// holds a record of owner and returns it as the release stored it.
func waitForReleasedNodeRecord(t *testing.T, old *releasedNode, owner domain.PeerIdentity) protocol.SignedIdentityRecord {
	t.Helper()
	var found protocol.SignedIdentityRecord
	waitForConditionMsg(t, 20*time.Second, "the release never wrote the publisher's record to its trust store", func() bool {
		paths, err := filepath.Glob(filepath.Join(old.dataDir, "trust-*.json"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			content, err := os.ReadFile(path)
			var file releasedTrustFile
			if err != nil || json.Unmarshal(content, &file) != nil {
				continue
			}
			for _, row := range file.Records {
				if row.Address != owner.String() || row.Network != networkName {
					continue
				}
				body, bodyErr := base64.RawURLEncoding.DecodeString(row.Body)
				sig, sigErr := base64.RawURLEncoding.DecodeString(row.Sig)
				if bodyErr != nil || sigErr != nil {
					t.Fatalf("the release stored an undecodable record row: %v %v", bodyErr, sigErr)
				}
				found = protocol.SignedIdentityRecord{Version: row.V, Body: body, Sig: sig}
				return true
			}
		}
		return false
	})
	return found
}
