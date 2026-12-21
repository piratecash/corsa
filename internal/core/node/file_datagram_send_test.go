package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service/filerouter"
	"github.com/piratecash/corsa/internal/core/service/filetransfer"
)

type fileTestEmitter struct {
	frames []datagram.OutboundFrame
	fail   bool
}

func (e *fileTestEmitter) EmitTo(_ context.Context, out datagram.OutboundFrame) bool {
	e.frames = append(e.frames, out)
	return !e.fail
}

// Select a canary peer from the actual signed record, then change the route
// before publication. This exercises the real admission and replay machinery,
// including a last-hop refusal after support was confirmed.
func TestFileDatagramAttempt(t *testing.T) {
	for _, test := range []string{"no_route", "rejected", "failed", "queued"} {
		t.Run(test, func(t *testing.T) {
			s, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
			peer := domain.PeerIdentityFromWire(dst.Address())
			layer := s.datagramLayer()
			addLocalContact(t, s, dst.identity)
			if err := s.SetFileDatagramCanary(peer); err != nil {
				t.Fatal(err)
			}
			if s.fileCanary(layer, peer) != nil {
				t.Fatal("contact keys alone authorized file datagrams")
			}
			record, _ := dst.SelfIdentityRecord()
			body, err := protocol.VerifyIdentityRecord(record, layer.network, peer)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.adoptLiveLayerRecord(layer.network, record, body, time.Now()); err != nil {
				t.Fatal(err)
			}
			selected := s.fileCanary(layer, peer)
			if selected == nil {
				t.Fatal("verified record did not authorize canary")
			}
			payload := domain.FileCommandPayload{Command: domain.FileActionChunkReq, Data: json.RawMessage(`{"file_id":"77fd5d6e-6641-4447-ae81-a0731f9b0042","offset":4}`)}
			box := identity.BoxPublicKeyBase64(dst.identity.BoxPublicKey)
			sealed, err := directmsg.SealFileCommandPayload(box, payload)
			if err != nil {
				t.Fatal(err)
			}
			a := fileCommandAttempt{fileActionKey: fileActionOf(payload), peer: peer, sealedBytes: sealed, bodyKey: sha256.Sum256(payload.Data)}
			var legacy []string
			router := filerouter.NewRouter(filerouter.RouterConfig{LocalID: layer.localID, OverlaySend: func(_ domain.PeerIdentity, b []byte) bool {
				frame, err := protocol.UnmarshalFileCommandFrame(b)
				if err != nil {
					t.Fatal(err)
				}
				legacy = append(legacy, frame.Payload)
				return true
			}})
			if test != "no_route" {
				decl := datagramPeerDeclarations()
				decl.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeFileTransfer})
				if test == "rejected" {
					decl.DeclaredDTypes = domain.ExplicitDTypes(nil)
				}
				addresses := installDatagramPeer(t, s, peer, datagramPeerConn{version: datagramTestPeerVersion, connectedAt: time.Now(), declared: &decl})
				if test == "rejected" && s.fileCanary(layer, peer) != nil {
					t.Fatal("signed record overrode live unsupported session")
				}
				if test == "rejected" {
					session := s.sessions[addresses[false]]
					saved := session.capabilities
					session.capabilities = []domain.Capability{domain.CapFileTransferV1}
					if s.fileCanary(layer, peer) != nil {
						t.Fatal("signed record overrode a live file_command-only session")
					}
					session.capabilities = saved
				}
			}
			emitter := &fileTestEmitter{fail: test == "failed"}
			pipeline, err := datagram.NewPipeline(datagram.PipelineConfig{
				Clock: layer.clock, Types: layer.types, ReplayCache: layer.replayCache, Reverse: layer.reverse,
				Scheduler: layer.scheduler, Emitter: emitter, Crypto: layer.admission, Metrics: layer.metrics,
				Advertised: s.localAdvertisedCapabilities(), Network: layer.network, LocalID: layer.localID,
			})
			if err != nil {
				t.Fatal(err)
			}
			local := &datagramLayer{datagramPlaneParts: layer.datagramPlaneParts, pipeline: pipeline}
			err = s.dispatchFileAttempt(router, local, selected, a)
			stats := s.FileTransportStats()
			if test != "failed" && err != nil {
				t.Fatal(err)
			}
			switch test {
			case "no_route", "rejected":
				if len(legacy) != 1 || legacy[0] != base64.RawURLEncoding.EncodeToString(sealed) || len(emitter.frames) != 0 {
					t.Fatal("fallback changed ciphertext or sent twice")
				}
				if (stats.FallbackNoRoute == 1) != (test == "no_route") || (stats.FallbackRejected == 1) != (test == "rejected") {
					t.Fatalf("incorrect fallback counts %+v", stats)
				}
			case "failed":
				if !errors.Is(err, filetransfer.ErrSendUnconfirmed) || len(legacy) != 0 || len(emitter.frames) != 2 || stats.Retries != 1 || !bytes.Equal(emitter.frames[0].Line, emitter.frames[1].Line) {
					t.Fatalf("uncertain write not retried verbatim: %v %+v", err, stats)
				}
			case "queued":
				if len(legacy) != 0 || len(emitter.frames) != 1 || !bytes.Equal(emitter.frames[0].Frame.Payload, sealed) || selected.queued[a.fileActionKey].hop != peer {
					t.Fatal("datagram was re-encoded or duplicated")
				}
				// An unrelated upload or download must not displace the route
				// used by this request, or prevent stall detection.
				for _, other := range []domain.FileCommandPayload{
					{Command: domain.FileActionChunkResp, Data: json.RawMessage(`{"file_id":"77fd5d6e-6641-4447-ae81-a0731f9b0042","offset":0,"data":"WA=="}`)},
					{Command: domain.FileActionChunkReq, Data: json.RawMessage(`{"file_id":"77fd5d6e-6641-4447-ae81-a0731f9b0043","offset":4}`)},
				} {
					next, err := directmsg.SealFileCommandPayload(box, other)
					if err != nil {
						t.Fatal(err)
					}
					if err := s.dispatchFileAttempt(router, local, selected, fileCommandAttempt{
						fileActionKey: fileActionOf(other), peer: peer, sealedBytes: next, bodyKey: sha256.Sum256(other.Data),
					}); err != nil {
						t.Fatal(err)
					}
				}
				if len(emitter.frames) != 3 || len(legacy) != 0 {
					t.Fatal("an unrelated transfer inherited the wrong next hop")
				}
				// A fresh attempt avoids the only previously used hop.
				a.sealedBytes, err = directmsg.SealFileCommandPayload(box, payload)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.dispatchFileAttempt(router, local, selected, a); err != nil {
					t.Fatal(err)
				}
				if len(legacy) != 1 || len(emitter.frames) != 3 {
					t.Fatal("retry used the same next hop")
				}
				s.fileDatagramStalled(peer, payload)
				if s.FileTransportStats().Stalls != 1 || s.fileCanary(layer, peer) != nil {
					t.Fatal("stale confirmation survived stall")
				}
				if err := s.sendFileAttempt(router, peer, box, payload); err != nil {
					t.Fatal(err)
				}
				if len(legacy) != 2 || legacy[1] == legacy[0] {
					t.Fatal("manager retry reused the old ciphertext")
				}
			}
		})
	}
}
