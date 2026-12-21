package node

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Exercise the production DHT roles. In particular, receiving a datagram
// request does not imply a file stream already exists for a legacy response.
func TestFileDatagramDirect(t *testing.T) {
	for _, tc := range []struct {
		name                string
		requests, responses bool
	}{
		{"receive_only", false, false},
		{"incoming_requests", true, false},
		{"incoming_responses", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := startFileDatagramEndpoint(t, "")
			reader := startFileDatagramEndpoint(t, owner.cfg.ListenAddress)
			readerID := domain.PeerIdentityFromWire(reader.Address())
			ownerID := domain.PeerIdentityFromWire(owner.Address())
			addLocalContact(t, reader, owner.identity)
			addLocalContact(t, owner, reader.identity)
			waitFor(t, 10*time.Second, "bidirectional file datagram negotiation", func() bool {
				return datagramReachableNow(t, reader, ownerID, domain.DTypeFileTransfer) &&
					datagramReachableNow(t, owner, readerID, domain.DTypeFileTransfer)
			})
			if tc.requests {
				if err := reader.SetFileDatagramCanary(ownerID); err != nil {
					t.Fatal(err)
				}
			}
			if tc.responses {
				if err := owner.SetFileDatagramCanary(readerID); err != nil {
					t.Fatal(err)
				}
			}
			checkFileDatagramDownload(t, reader, owner, tc.requests, tc.responses)
			if tc.requests && tc.responses {
				// Turn off the canary without restarting either endpoint.
				for _, node := range []*Service{reader, owner} {
					if err := node.SetFileDatagramCanary(); err != nil {
						t.Fatal(err)
					}
				}
				checkFileDatagramDownload(t, reader, owner, false, false)
			}
		})
	}
}

func startFileDatagramEndpoint(t *testing.T, upstream string) *Service {
	t.Helper()
	cfg, keys := readyTestInputs(t)
	cfg.ListenAddress = freeAddress(t)
	cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
	if upstream != "" {
		cfg.ConnectOnly = upstream
		cfg.BootstrapPeers = []string{upstream}
	}
	s, err := NewDHTService(deriveTestAdvertisePort(cfg), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	if upstream == "" {
		s.connManager.config.MaxSlotsFn = func() int { return 0 }
	}
	ctx, cancel := context.WithCancel(t.Context())
	_, stop := startTestService(t, ctx, cancel, s)
	t.Cleanup(stop)
	return s
}

// Keep the datagram transport and its discovery types, but model a build
// which does not implement file_transfer. The registry is complete before
// publication, so the signed record and both handshakes agree.
type noFileDatagramConstructor struct{}

func (noFileDatagramConstructor) Build(s *Service, metrics *datagram.Metrics) (*datagramLayer, error) {
	parts, err := newDatagramPlaneParts(s, metrics, datagramPlaneOpts{layerKeyTimers: runtimeLayerKeyTimers{}})
	if err != nil {
		return nil, err
	}
	parts.types = datagram.NewTypeRegistry()
	if err := registerIdentityDiscoveryTypes(parts.types, s, parts.network); err != nil {
		return nil, err
	}
	if err := registerDMControlTypes(parts.types, s); err != nil {
		return nil, err
	}
	if err := registerLayerKeyExchange(parts.types, parts.layerKeys); err != nil {
		return nil, err
	}
	return assembleDatagramLayer(s, parts)
}

func startNodeWithoutFileDatagrams(t *testing.T) *Service {
	t.Helper()
	cfg, keys := readyTestInputs(t)
	cfg.ListenAddress = freeAddress(t)
	cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
	cfg = deriveTestAdvertisePort(cfg)
	r, err := prepareFindNodeReadyFullResponderConstruction(cfg, keys)
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.buildWithOptions(cfg, keys, nil, noFileDatagramConstructor{}, findNodeReadyOptions{loadedInbound: true, ensureUnknownInbound: true})
	if err != nil {
		t.Fatal(err)
	}
	s.localD2 = &localD2Lookup{xorRelay: true, pending: make(map[domain.FindNodeRequestID]*localD2Request)}
	s.connManager.config.MaxSlotsFn = func() int { return 0 }
	ctx, cancel := context.WithCancel(t.Context())
	_, stop := startTestService(t, ctx, cancel, s)
	t.Cleanup(stop)
	if slices.Contains(declaredFrameDTypes(t, s.welcomeFrame("challenge", "")), domain.DTypeFileTransfer) {
		t.Fatal("old peer declared the new file dtype")
	}
	return s
}

func TestFileDatagramCanaryRequiresDestinationSupport(t *testing.T) {
	owner := startNodeWithoutFileDatagrams(t)
	reader := startFileDatagramEndpoint(t, owner.cfg.ListenAddress)
	ownerID := domain.PeerIdentityFromWire(owner.Address())
	addLocalContact(t, reader, owner.identity)
	addLocalContact(t, owner, reader.identity)
	waitFor(t, 10*time.Second, "direct session with old peer", func() bool {
		return datagramReachableNow(t, reader, ownerID, domain.DTypeGetIdentity)
	})
	// A successful fallback alone would also pass after reconnecting.
	// The connection ID is monotonic even if the peer's address is reused.
	connection := func() domain.ConnID {
		reader.peerMu.RLock()
		defer reader.peerMu.RUnlock()
		for _, session := range reader.sessions {
			if session.peerIdentity == ownerID && !session.eligibilityEnded.Load() {
				return session.connID
			}
		}
		return 0
	}
	before := connection()
	if before == 0 {
		t.Fatal("no live connection to old peer")
	}
	q, err := datagram.NewReachabilityQuery(datagram.ReachabilityQueryOpts{Dst: ownerID, DType: domain.DTypeFileTransfer})
	if err != nil {
		t.Fatal(err)
	}
	if probe, err := reader.datagramLayer().scheduler.Reachable(t.Context(), q); err != nil || !probe.UnsupportedDType() {
		t.Fatalf("expected unsupported_dtype for file_transfer, got %+v, %v", probe, err)
	}
	frame := newServiceDatagram(t, reader, ownerID, domain.DTypeFileTransfer, domain.RoutePolicyBest)
	send := reader.datagramLayer().pipeline.SendLocal(t.Context(), datagram.LocalSenderFileTransfer, datagram.LocalSendOpts{Frame: frame})
	if reason, rejected := send.Rejection(); !rejected || reason != datagram.RejectionUnsupportedDType {
		t.Fatalf("expected send rejection for unsupported dtype, got %v", send)
	}
	if err := reader.SetFileDatagramCanary(ownerID); err != nil {
		t.Fatal(err)
	}
	checkFileDatagramDownload(t, reader, owner, false, false)
	if after := connection(); after != before {
		t.Fatalf("unsupported file dtype interrupted connection %d: now %d", before, after)
	}
}

func TestFileDatagramThroughRelayWithoutFileHandler(t *testing.T) {
	relay := startNodeWithoutFileDatagrams(t)
	reader := startFileDatagramEndpoint(t, relay.cfg.ListenAddress)
	owner := startFileDatagramEndpoint(t, relay.cfg.ListenAddress)
	for _, pair := range [][2]*Service{{reader, owner}, {owner, reader}} {
		s, peer := pair[0], pair[1]
		dst := domain.PeerIdentityFromWire(peer.Address())
		addLocalContact(t, s, peer.identity)
		// The endpoints share no session. Use the actual peer's signed
		// record, checked and stored through the normal verified import.
		record, _ := peer.SelfIdentityRecord()
		network := s.datagramLayer().network
		body, err := protocol.VerifyIdentityRecord(record, network, dst)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(body.DTypes.Types(), domain.DTypeFileTransfer) {
			t.Fatal("signed identity record missing file_transfer")
		}
		if _, err := s.adoptLiveLayerRecord(network, record, body, time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := s.SetFileDatagramCanary(dst); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 12*time.Second, "file route via relay without file handler", func() bool {
			return datagramReachableNow(t, s, dst, domain.DTypeFileTransfer)
		})
	}
	before := relay.datagramMetrics.Snapshot().Forwarded
	checkFileDatagramDownload(t, reader, owner, true, true)
	if n := relay.datagramMetrics.Snapshot().Forwarded - before; n < 6 {
		t.Fatalf("relay forwarded %d datagrams, want at least six", n)
	}
}

func fileDatagramSent(s *Service) datagram.LocalSendCounts {
	return s.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderFileTransfer.String()]
}

func fileDatagramHandled(s *Service) datagram.HandlerCounts {
	return s.datagramLayer().types.HandlerStats()[domain.DTypeFileTransfer.String()][domain.DatagramModeRouted.String()]
}

type fileIngressSample struct {
	Accepted uint64 `json:"accepted"`
	First    uint64 `json:"first_chunks"`
	FirstNS  uint64 `json:"first_chunk_ns"`
	Done     uint64 `json:"completed"`
	DoneNS   uint64 `json:"completion_ns"`
}

type fileSummarySample struct {
	Outbound FileTransportStats `json:"outbound"`
	Legacy   fileIngressSample  `json:"file_command"`
	Datagram fileIngressSample  `json:"datagram"`
}

func sampleFileSummary(t *testing.T, s, peer *Service, id domain.FileID) fileSummarySample {
	t.Helper()
	raw, err := s.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var summary struct {
		File json.RawMessage `json:"file_transfer"`
	}
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{s.Address(), peer.Address(), string(id), "example.bin"} {
		if bytes.Contains(summary.File, []byte(private)) {
			t.Fatal("file_transfer diagnostics exposed peer or file details")
		}
	}
	var metrics fileSummarySample
	if err := json.Unmarshal(summary.File, &metrics); err != nil {
		t.Fatal(err)
	}
	return metrics
}

func checkFileDatagramDownload(t *testing.T, reader, owner *Service, requests, responses bool) {
	t.Helper()
	// One full-size chunk and one tail force two chunk_request/response
	// pairs before file_downloaded and file_downloaded_ack.
	data := append(bytes.Repeat([]byte{0xa5}, int(domain.DefaultChunkSize)), "a different tail"...)
	id := offerDHTFile(t, reader, owner, data)
	nodes := []*Service{reader, owner}
	stats := []fileSummarySample{sampleFileSummary(t, reader, owner, id), sampleFileSummary(t, owner, reader, id)}
	sends := []datagram.LocalSendCounts{fileDatagramSent(reader), fileDatagramSent(owner)}
	handles := []datagram.HandlerCounts{fileDatagramHandled(owner), fileDatagramHandled(reader)}
	t.Cleanup(func() {
		if t.Failed() {
			for i, s := range nodes {
				_, _, state, _ := s.FileTransferProgress(id, i == 1)
				t.Logf("endpoint %d state=%s sent=%+v handled=%+v", i, state, fileDatagramSent(s), fileDatagramHandled(s))
			}
		}
	})
	if err := reader.StartFileDownload(id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, "file download and acknowledgement", func() bool {
		_, _, rx, _ := reader.FileTransferProgress(id, false)
		_, _, tx, _ := owner.FileTransferProgress(id, true)
		return rx == "completed" && tx == "completed"
	})
	got, err := os.ReadFile(reader.FileTransferFilePath(id, false))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d of %d bytes: %v", len(got), len(data), err)
	}
	directions := []struct {
		canary        bool
		chunk, finish domain.FileAction
	}{
		{requests, domain.FileActionChunkReq, domain.FileActionDownloaded},
		{responses, domain.FileActionChunkResp, domain.FileActionDownloadedAck},
	}
	for i, d := range directions {
		var want uint64
		if d.canary {
			want = 3
			// Handler accounting follows the manager's state transition.
			waitFor(t, 2*time.Second, "all file datagram handlers returned", func() bool {
				return fileDatagramHandled(nodes[1-i]).Calls >= handles[i].Calls+want
			})
		}
		sent, handled := fileDatagramSent(nodes[i]), fileDatagramHandled(nodes[1-i])
		if sent.Attempts-sends[i].Attempts != want || sent.Queued-sends[i].Queued != want ||
			handled.Calls-handles[i].Calls != want || handled.Accepted-handles[i].Accepted != want {
			t.Fatalf("direction %d: want %d queued and accepted file datagrams, sent %+v -> %+v, handled %+v -> %+v", i, want, sends[i], sent, handles[i], handled)
		}
		// In particular, successful datagrams must not also generate a legacy copy.
		after := sampleFileSummary(t, nodes[i], nodes[1-i], id).Outbound
		for action, count := range map[domain.FileAction]uint64{d.chunk: 2, d.finish: 1} {
			legacy := after.Legacy[action] - stats[i].Outbound.Legacy[action]
			routed := after.Datagram[action] - stats[i].Outbound.Datagram[action]
			if legacy+routed != count || d.canary && legacy != 0 || !d.canary && routed != 0 {
				t.Fatalf("%s (canary=%t): legacy=%d datagram=%d, want %d on one transport", action, d.canary, legacy, routed, count)
			}
		}
		// The milestone and outcome counters are updated after the manager
		// commits. Check the actual incoming path, including asymmetric runs.
		prev := stats[1-i]
		var current fileSummarySample
		waitFor(t, 2*time.Second, "three inbound file commands accounted for", func() bool {
			current = sampleFileSummary(t, nodes[1-i], nodes[i], id)
			return current.Legacy.Accepted+current.Datagram.Accepted >= prev.Legacy.Accepted+prev.Datagram.Accepted+3
		})
		start, end, otherStart, otherEnd := prev.Legacy, current.Legacy, prev.Datagram, current.Datagram
		if d.canary {
			start, end, otherStart, otherEnd = otherStart, otherEnd, start, end
		}
		if end.Accepted != start.Accepted+3 || otherStart != otherEnd {
			t.Fatalf("wrong ingress attribution for %s: %+v -> %+v", d.chunk, prev, current)
		}
		if d.chunk == domain.FileActionChunkResp {
			if end.First != start.First+1 || end.Done != start.Done+1 || end.FirstNS <= start.FirstNS || end.DoneNS <= start.DoneNS {
				t.Fatalf("missing or duplicate download milestones: %+v -> %+v", start, end)
			}
		} else if end.First != 0 || end.Done != 0 || end.FirstNS != 0 || end.DoneNS != 0 {
			t.Fatalf("uploader was credited with download milestones: %+v", end)
		}
	}
}
