package node

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func installDMTestPipeline(t *testing.T, s *Service, scheduler *datagram.Scheduler, emitter datagram.FrameEmitter) {
	t.Helper()
	layer := s.datagramLayer()
	pipeline, err := datagram.NewPipeline(datagram.PipelineConfig{
		Clock: layer.clock, Types: layer.types, ReplayCache: layer.replayCache, Reverse: layer.reverse,
		Scheduler: scheduler, Emitter: emitter, Crypto: layer.admission, Metrics: layer.metrics,
		Advertised: s.localAdvertisedCapabilities(), Network: layer.network, LocalID: layer.localID,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.datagramPlane.Store(&datagramLayer{datagramPlaneParts: layer.datagramPlaneParts, pipeline: pipeline, outbound: layer.outbound})
}

func checkDMFallback(t *testing.T, s *Service, want string) {
	t.Helper()
	raw, err := s.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		Selection map[string]map[string]uint64 `json:"transport_selection"`
	}
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"fallback_prepare", "fallback_no_receipt", "fallback_uncertain"} {
		var expected uint64
		if field == want {
			expected = 1
		}
		if got := summary.Selection["dm"][field]; got != expected {
			t.Fatalf("%s = %d, want %d", field, got, expected)
		}
	}
}

// Keep the live destination proof independent of the scheduler's view of
// the last hop. The latter can lose the route or change its declarations
// between selection and enqueue. With no D2 neighbors, a fallback is visible
// as one lookup and a parked row, without a second network fixture.
func TestDMDatagramDispatch(t *testing.T) {
	for _, test := range []string{"default", "unsigned", "strict", "echo", "reseed_sent", "reseed_unsent", "prepare", "no_route", "rejected", "failed", "queued"} {
		t.Run(test, func(t *testing.T) {
			cfg, key := readyTestInputs(t)
			cfg.EnableDatagramV1 = true
			s, err := NewXORLookupService(cfg, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.WaitBackground)
			dst := newDatagramLayerService(t, true)
			peer := domain.PeerIdentityFromWire(dst.Address())
			layer := s.datagramLayer()
			addLocalContact(t, s, dst.identity)
			record, _ := dst.SelfIdentityRecord()
			body, err := protocol.VerifyIdentityRecord(record, layer.network, peer)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.adoptLiveLayerRecord(layer.network, record, body, time.Now()); err != nil {
				t.Fatal(err)
			}
			if test != "default" {
				if err := s.SetDatagramPeers(domain.DTypeDM, peer); err != nil {
					t.Fatal(err)
				}
			}
			view := newDatagramLayerService(t, true)
			if test != "no_route" {
				decl := datagramPeerDeclarations()
				decl.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeDM})
				if test == "rejected" {
					decl.DeclaredDTypes = domain.ExplicitDTypes(nil)
				}
				installDatagramPeer(t, view, peer, datagramPeerConn{version: datagramTestPeerVersion, connectedAt: time.Now(), declared: &decl})
			}
			emitter := &fileTestEmitter{fail: test == "failed"}
			installDMTestPipeline(t, s, view.datagramLayer().scheduler, emitter)

			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC().Truncate(time.Second)
			ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: s.Address(), Recipient: dst.Address()}
			wire := sealLayeredDMForTest(t, key, dst.identity, ref, "one dispatch", at)
			env := protocol.Envelope{Topic: ref.Topic, ID: id, Sender: ref.Sender, Recipient: ref.Recipient, Flag: protocol.MessageFlagImmutable,
				Payload: []byte(wire), CreatedAt: at, ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
			switch test {
			case "unsigned":
				env.ReceiptSignature = domain.ReceiptSignatureUnsigned
			case "strict":
				env.ReceiptSignature = domain.ReceiptSignatureStrict
			case "echo":
				env.Via = "inbound"
			case "prepare":
				// The receipt policy does not match the sealed inner envelope.
				env.ReceiptSignature = domain.ReceiptSignatureNegotiated
			}
			if test == "reseed_sent" || test == "reseed_unsent" {
				outbox := newEmissionOutbox(OutboxEntry{Envelope: env})
				if test == "reseed_unsent" {
					outbox.markNeverEmitted(ref)
				}
				s.RegisterDeliveryOutbox(outbox)
			} else {
				s.deliveryMu.Lock()
				s.registerAwaitingDeliveredLocked(env, at, true)
				s.deliveryMu.Unlock()
			}
			dispatch := func(due dueDispatch) deliveryRetryEntry {
				t.Helper()
				if !s.startD4(due) {
					t.Fatal("D4 worker refused dispatch")
				}
				d := &s.localD2.delivery
				waitFor(t, time.Second, "D4 worker", func() bool {
					d.mu.Lock()
					defer d.mu.Unlock()
					return d.sending == (messageIdentity{})
				})
				s.deliveryMu.RLock()
				defer s.deliveryMu.RUnlock()
				entry := s.awaitingDelivered[messageIdentityOf(env)]
				if entry == nil || string(entry.Envelope.Payload) != wire {
					t.Fatal("dispatch settled or replaced the original envelope")
				}
				return *entry
			}
			entry := dispatch(dueDispatch{env: env})
			stats := s.datagramSelectionStats()[domain.DTypeDM]
			lookups := s.DHTStats().LookupFailures
			queued := test == "queued" || test == "reseed_unsent"
			if !queued && test != "failed" {
				if len(emitter.frames) != 0 || !entry.waitingD4 || !entry.ClaimedAt.IsZero() || entry.Attempts != 0 || lookups != 1 {
					t.Fatalf("ordinary D4 unavailable after refusal, stats %+v, lookups %d", stats, lookups)
				}
				if (stats.NoRoute == 1) != (test == "no_route") || (stats.Rejected == 1) != (test == "rejected") {
					t.Fatalf("unexpected selection outcomes %+v", stats)
				}
				if test == "prepare" {
					checkDMFallback(t, s, "fallback_prepare")
				} else {
					checkDMFallback(t, s, "")
				}
				return
			}
			checkDMFallback(t, s, "")
			if len(emitter.frames) != 1 || lookups != 0 || entry.ClaimedAt.IsZero() || entry.paths&dmViaDatagram == 0 || (entry.paths&dmViaUncertain != 0) != (test == "failed") {
				t.Fatalf("expected one datagram and no D4 lookup, stats %+v, lookups %d", stats, lookups)
			}
			if queued && (stats.Queued != 1 || entry.Attempts != 1 || entry.LastEmittedAt.IsZero()) ||
				test == "failed" && (stats.Failed != 1 || entry.Attempts != 0 || !entry.LastEmittedAt.IsZero()) {
				t.Fatalf("incorrect attempt charge %+v, attempts %d", stats, entry.Attempts)
			}
			frame := emitter.frames[0].Frame
			inner, err := protocol.OpenDMDatagram(layer.network, dst.identity, layer.localID, frame.Payload)
			if err != nil || frame.Class != domain.DatagramClassBulk || frame.DType != domain.DTypeDM ||
				frame.Mode != domain.DatagramModeRouted || inner.Body != wire || inner.ID != ref.ID {
				t.Fatalf("wrong transport or envelope: %v", err)
			}

			// No signed receipt. Age the claim and let the next dispatch
			// handle uncertainty or a lost receipt via D4 only.
			previous := at.Add(-time.Minute)
			s.deliveryMu.Lock()
			s.awaitingDelivered[messageIdentityOf(env)].ClaimedAt = previous
			s.deliveryMu.Unlock()
			retry := dispatch(dueDispatch{env: env, claimedAt: previous})
			if len(emitter.frames) != 1 || !retry.waitingD4 || s.DHTStats().LookupFailures != 1 ||
				s.confirmDatagramChoice(layer, peer, domain.DTypeDM, false) {
				t.Fatal("missing receipt did not fence support and retry via D4")
			}
			want := "fallback_no_receipt"
			if test == "failed" {
				want = "fallback_uncertain"
			}
			checkDMFallback(t, s, want)
			// A later D4 retry cannot count the same handoff twice.
			dispatch(dueDispatch{env: env, claimedAt: retry.ClaimedAt})
			checkDMFallback(t, s, want)
		})
	}
}

// Simulate a lost receipt after the receiving node has successfully queued
// it. Every other frame, including the subsequent D4 exchange, goes over TCP.
type loseDMReceipt struct{ datagram.FrameEmitter }

func (e loseDMReceipt) EmitTo(ctx context.Context, out datagram.OutboundFrame) bool {
	return out.Frame.DType == domain.DTypeDeliveryReceipt || e.FrameEmitter.EmitTo(ctx, out)
}

func TestDMDatagramLostReceipt(t *testing.T) {
	a, outbox := startReceiptDatagramEndpoint(t, "")
	b, inbox := startReceiptDatagramEndpoint(t, a.cfg.ListenAddress)
	installDMTestPipeline(t, b, b.datagramLayer().scheduler, loseDMReceipt{b.datagramLayer().outbound})
	for _, tc := range []struct {
		from, to *Service
		dtype    domain.DType
	}{{a, b, domain.DTypeDM}, {b, a, domain.DTypeDeliveryReceipt}} {
		addLocalContact(t, tc.from, tc.to.identity)
		peer := domain.PeerIdentityFromWire(tc.to.Address())
		if err := tc.from.SetDatagramPeers(tc.dtype, peer); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 12*time.Second, "confirmed direct session", func() bool {
			return datagramReachableNow(t, tc.from, peer, tc.dtype) && tc.from.confirmDatagramChoice(tc.from.datagramLayer(), peer, tc.dtype, false)
		})
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := b.SubscribeLocalChanges()
	defer unsubscribe()
	at := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: a.Address(), Recipient: b.Address()}
	wire := sealLayeredDMForTest(t, a.identity, b.identity, ref, "one inbox event", at)
	msg := incomingMessage{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient, Flag: protocol.MessageFlagImmutable, CreatedAt: at, Body: wire}
	if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
		t.Fatalf("send: %v %s", ok, code)
	}
	waitFor(t, 15*time.Second, "first receipt queued but lost", func() bool {
		return b.datagramSelectionStats()[domain.DTypeDeliveryReceipt].Queued == 1
	})
	key := a.ownMessageIdentity(id, ref.Recipient)
	a.deliveryMu.Lock()
	entry := a.awaitingDelivered[key]
	if entry == nil || entry.Attempts != 1 || entry.paths != dmViaDatagram {
		a.deliveryMu.Unlock()
		t.Fatal("first handoff should leave exactly one pending datagram attempt")
	}
	entry.ClaimedAt = at.Add(-time.Minute)
	entry.LastEmittedAt = entry.ClaimedAt
	entry.NextAttemptAt = time.Now()
	a.deliveryMu.Unlock()
	a.retryDueDeliveries(time.Now())
	waitFor(t, 12*time.Second, "D4 duplicate returns a signed delivered receipt", func() bool {
		row, ok, err := outbox.store.EntryByRef(t.Context(), ref)
		if err != nil {
			t.Fatal(err)
		}
		a.deliveryMu.RLock()
		defer a.deliveryMu.RUnlock()
		return ok && row.DeliveryStatus == chatlog.StatusDelivered && a.awaitingDelivered[key] == nil
	})
	checkDMFallback(t, a, "fallback_no_receipt")
	if b.confirmDatagramChoice(b.datagramLayer(), domain.PeerIdentityFromWire(a.Address()), domain.DTypeDeliveryReceipt, false) {
		t.Fatal("D4 retry did not invalidate the missing receipt's datagram path")
	}
	newMessages := 0
	for len(events) > 0 {
		if event := <-events; event.Type == protocol.LocalChangeNewMessage && event.MessageID == ref.ID {
			newMessages++
		}
	}
	row, ok, err := inbox.store.EntryByRef(t.Context(), ref)
	if err != nil || !ok || row.Body != wire || newMessages != 1 ||
		a.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderDM.String()].Attempts != 1 ||
		receiptDatagramAttempts(b) != 1 {
		t.Fatalf("D4 retry changed or duplicated the delivered envelope: %v, events %d", err, newMessages)
	}
}
