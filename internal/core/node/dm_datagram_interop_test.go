//go:build interop

package node

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// TestDMDatagramMixedRelease runs three stock binaries. The same v3.2.78
// node is the first DM's endpoint and the only possible relay for the second.
// Run under scripts/heavy-run.sh, with both paths absolute. --version can
// print 3.2.78 for both builds, so check the live declarations as well.
func TestDMDatagramMixedRelease(t *testing.T) {
	released, current := os.Getenv("CORSA_INTEROP_V3278"), os.Getenv("CORSA_TEST_NODE_BINARY")
	if released == "" || current == "" {
		t.Skip("set CORSA_INTEROP_V3278 and CORSA_TEST_NODE_BINARY")
	}
	fuse := requireNetworkFuse(t)
	requireHeavyRunLock(t)
	old := describeRelease(t, fuse, released, 33)
	if old.release != "3.2.78" {
		t.Fatalf("expected 3.2.78, got %s", old.release)
	}
	now := describeRelease(t, fuse, current, 33)
	r := prepareReleasedNode(t)
	r.start(t, fuse, old, string(r.listen)) // listen only
	a := startReleasedNode(t, fuse, now, string(r.listen))
	b := startReleasedNode(t, fuse, now, string(r.listen))

	rpc := func(n *releasedNode, command string, args map[string]any, out any) {
		t.Helper()
		v, err := n.rpc(command, args)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(v, out); err != nil {
			t.Fatalf("%s: %v", command, err)
		}
	}
	selectPeer := func(src, dst *releasedNode, family domain.DType) {
		t.Helper()
		var reply json.RawMessage
		rpc(src, "setDatagramPeers", map[string]any{"dtype": family, "peers": dst.keys.Address}, &reply)
		waitForConditionMsg(t, 12*time.Second, "missing expected destination evidence for "+family.String(), func() bool {
			var report datagramSupportReport
			rpc(src, "explainDatagramSupport", map[string]any{"identity": dst.keys.Address}, &report)
			f := report.Families[family]
			if !f.Selected || !f.Fresh {
				return false
			}
			if dst == r {
				return !f.PreferDatagram && !f.Confirmed && f.FallbackReason == "session_unsupported"
			}
			return f.PreferDatagram && f.Confirmed && f.Source == "identity_record"
		})
	}
	// A standalone node has no Desktop sendDm. Submit a layered envelope
	// through the production raw RPC and verify its exact copy at the receiver.
	send := func(dst *releasedNode, wantDatagrams uint64) (domain.MessageRef, string) {
		t.Helper()
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		at := time.Now().UTC().Truncate(time.Second)
		ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: a.keys.Address, Recipient: dst.keys.Address}
		wire := sealLayeredDMForTest(t, a.keys, dst.keys, ref, "mixed versions", at)
		var reply protocol.Frame
		rpc(a, "sendMessage", map[string]any{"topic": "dm", "address": ref.Sender, "recipient": ref.Recipient, "id": ref.ID,
			"flag": "sender-delete", "created_at": at.Format(time.RFC3339), "body": wire}, &reply)
		if reply.Type != "message_stored" || reply.ID != ref.ID {
			t.Fatalf("send: %s %s", reply.Type, reply.Code)
		}
		waitForConditionMsg(t, 15*time.Second, "expected confirmed transport", func() bool {
			var stats domain.DHTStats
			rpc(a, "getDHTStats", nil, &stats)
			return stats.DeliveredDHT == 1 && stats.DeliveredDatagram == wantDatagrams && stats.DeliveredUnknown == 0
		})
		var got protocol.Frame
		rpc(dst, "fetchMessage", map[string]any{"topic": ref.Topic, "id": ref.ID}, &got)
		if got.Item == nil || got.Item.Body != wire {
			t.Fatal("receiver did not retain the original envelope")
		}
		return ref, wire
	}

	type summary struct {
		Selection map[string]transportCounters `json:"transport_selection"`
		Handlers  datagram.HandlerStatsSnapshot
		Metrics   struct{ Forwarded uint64 }
	}
	read := func(n *releasedNode) summary {
		t.Helper()
		var snap summary
		rpc(n, "fetchDatagramSummary", nil, &snap)
		return snap
	}

	selectPeer(a, r, domain.DTypeDM)
	ref, wire := send(r, 0)
	if dm := read(a).Selection["dm"]; dm.Unconfirmed != 1 || dm.Queued != 0 {
		t.Fatalf("old destination should skip datagram delivery: %+v", dm)
	}
	var receipts protocol.Frame
	rpc(a, "fetchDeliveryReceipts", nil, &receipts)
	if len(receipts.Receipts) != 1 {
		t.Fatal("missing D4 receipt")
	}
	receipt, err := receiptFromReceiptFrame(receipts.Receipts[0])
	if err != nil || receipt.Status != protocol.ReceiptStatusDelivered {
		t.Fatalf("unexpected receipt: %v", err)
	}
	inspection, err := directmsg.InspectEnvelope(ref.Sender, identity.PublicKeyBase64(a.keys.PublicKey), ref.Recipient, wire)
	if err != nil || inspection.Fingerprint.IsZero() {
		t.Fatalf("invalid envelope: %v", err)
	}
	receipt.EnvelopeFingerprint = inspection.Fingerprint
	if err := protocol.VerifyDeliveryReceipt(networkName, ref, receipt, identity.PublicKeyBase64(r.keys.PublicKey), receipt.Signature); err != nil {
		t.Fatal(err)
	}

	// Resolve each declaration before importing its contact keys. Imported
	// keys allow encrypted receipt sends but cannot prove handler support.
	for _, pair := range [][2]*releasedNode{{a, b}, {b, a}} {
		src, dst := pair[0], pair[1]
		kind := domain.DTypeDM
		if src == b {
			kind = domain.DTypeDeliveryReceipt
		}
		keys := dst.keys
		waitForConditionMsg(t, 25*time.Second, "route to destination for "+kind.String(), func() bool {
			// Each query only covers one hop. Do not spend a lookup
			// while the relay is still establishing the second link.
			for _, hop := range []*releasedNode{src, r} {
				var result struct{ Reachable bool }
				rpc(hop, "datagramReachable", map[string]any{"identity": keys.Address, "dtype": kind}, &result)
				if !result.Reachable {
					return false
				}
			}
			return true
		})
		var reply protocol.Frame
		rpc(src, "resolveIdentity", map[string]any{"address": keys.Address}, &reply)
		selectPeer(src, dst, kind)
		contact := protocol.ContactFrame{Address: keys.Address, PubKey: identity.PublicKeyBase64(keys.PublicKey),
			BoxKey: identity.BoxPublicKeyBase64(keys.BoxPublicKey), BoxSig: identity.SignBoxKeyBinding(keys)}
		rpc(src, "importContacts", map[string]any{"contacts": []protocol.ContactFrame{contact}}, &reply)
		if reply.Type != "contacts_imported" {
			t.Fatalf("import contact: %s", reply.Code)
		}
	}
	before := read(r).Metrics.Forwarded
	send(b, 1)
	// Authenticated datagram receipts do not enter the ordinary RPC backlog.
	// Verify acceptance in both handlers and actual transit at the old binary.
	waitForConditionMsg(t, 5*time.Second, "expected DM and receipt datagrams via v3.2.78", func() bool {
		sender, target := read(a), read(b)
		return sender.Selection["dm"].Queued == 1 && target.Selection["delivery_receipt"].Queued == 1 &&
			sender.Handlers.ByDType["delivery_receipt"]["routed"].Accepted == 1 &&
			target.Handlers.ByDType["dm"]["routed"].Accepted == 1 && read(r).Metrics.Forwarded >= before+2
	})
}
