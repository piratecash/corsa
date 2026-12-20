package node

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Use the actual signed wire frame and replay cache. The neighbour has a
// different identity and need not be a contact of either endpoint.
func TestFileDatagramIngress(t *testing.T) {
	author := newDatagramLayerService(t, true)
	dst := newDatagramLayerService(t, true)
	relay := domain.PeerIdentity{9}
	neighbour := acceptedLegacyDatagramNeighbour(relay, datagramOutboundSession)
	build := func(cmd domain.FileAction, class domain.DatagramClass) protocol.DatagramFrame {
		t.Helper()
		sealed, err := directmsg.SealFileCommandPayload(identity.BoxPublicKeyBase64(dst.identity.BoxPublicKey),
			domain.FileCommandPayload{Command: cmd, Data: json.RawMessage("{}")})
		if err != nil {
			t.Fatal(err)
		}
		frame := newServiceDatagram(t, author, domain.PeerIdentityFromWire(dst.Address()), domain.DTypeFileTransfer, domain.RoutePolicyBest)
		frame.Payload, frame.Class = sealed, class
		signed, err := protocol.SignDatagram(frame, domain.NetworkID(networkName), author.identity.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	drop := func(frame protocol.DatagramFrame, reason datagram.DropReason, cause error) {
		t.Helper()
		before := datagramDropCount(dst, reason)
		result := dst.handleDatagramFrame(t.Context(), mustDatagramLine(t, frame), neighbour)
		if result.Accepted() || result.BanWorthy() != (reason == datagram.DropSignature) ||
			datagramDropCount(dst, reason) != before+1 || (cause != nil && !errors.Is(result.Err(), cause)) {
			t.Fatalf("want %s (%v), got %+v: %v", reason, cause, result, result.Err())
		}
	}

	request := build(domain.FileActionChunkReq, domain.DatagramClassControl)
	drop(request, datagram.DropUnauthorized, errFileDatagramSource)
	addLocalContact(t, dst, author.identity)
	bad := request.Clone()
	bad.Payload[0] ^= 1
	drop(bad, datagram.DropSignature, nil)
	if got := fileDatagramHandled(dst); got.Calls != 0 {
		t.Fatalf("unauthorized file reached handler: %+v", got)
	}
	// A temporary startup failure releases the reservation. After startup
	// the same command reaches the manager, where its missing file is final.
	drop(request, datagram.DropHandlerFailed, errFileTransferNotInitialized)
	dst.initFileTransfer()
	t.Cleanup(dst.stopFileTransfer)
	drop(request, datagram.DropHandlerRejected, errFileCommandRejected)
	drop(request, datagram.DropReplayDuplicate, nil)
	drop(build(domain.FileActionChunkReq, domain.DatagramClassBulk), datagram.DropHandlerRejected, errFileDatagramClass)
	drop(build(domain.FileActionChunkResp, domain.DatagramClassControl), datagram.DropHandlerRejected, errFileDatagramClass)
	drop(build("unknown", domain.DatagramClassControl), datagram.DropHandlerRejected, errFileDatagramClass)
	raw, err := dst.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Files struct {
			Unknown       uint64  `json:"unknown_mapping_or_sender"`
			WrongEpoch    *uint64 `json:"wrong_epoch"`
			Untrusted     uint64  `json:"untrusted"`
			ClassMismatch uint64  `json:"class_mismatch"`
		} `json:"file_transfer"`
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	counts := report.Files
	if counts.Unknown != 1 || counts.WrongEpoch == nil || *counts.WrongEpoch != 0 || counts.Untrusted != 1 || counts.ClassMismatch != 3 {
		t.Fatalf("file command refusals: %+v", counts)
	}
}

func TestFileDatagramSameSealedChunk(t *testing.T) {
	src, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(domain.ChunkResponsePayload{FileID: domain.FileID(id), Data: base64.StdEncoding.EncodeToString(make([]byte, domain.DefaultChunkSize)), Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	cmd := domain.FileCommandPayload{Command: domain.FileActionChunkResp, Data: raw}
	encoded, err := directmsg.EncryptFileCommandPayload(identity.BoxPublicKeyBase64(dst.identity.BoxPublicKey), cmd)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	frame := newServiceDatagram(t, src, domain.PeerIdentityFromWire(dst.Address()), domain.DTypeFileTransfer, domain.RoutePolicyBest)
	frame.Class, frame.Payload = fileDatagramClass(cmd.Command), sealed
	signed, err := protocol.SignDatagram(frame, domain.NetworkID(networkName), src.identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := protocol.ParseDatagramFrameLine(mustDatagramLine(t, signed))
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Class != domain.DatagramClassBulk || len(parsed.Payload) > domain.DatagramBulkPayloadCap ||
		base64.RawURLEncoding.EncodeToString(parsed.Payload) != encoded {
		t.Fatal("wire payload was re-encoded or did not fit the bulk class")
	}
	got, err := directmsg.OpenFileCommandPayload(dst.identity, parsed.Payload)
	if err != nil || got.Command != cmd.Command || string(got.Data) != string(raw) {
		t.Fatalf("file command round trip: %v", err)
	}

	// Use the actual wire sizes and production weights. A small control
	// frame must pass a backlog of full chunks, and both chunks must drain.
	q := datagram.NewWeightedQueue(datagram.WeightedQueueConfig{Caps: datagram.DefaultLimits().Queue})
	control := newServiceDatagram(t, src, signed.Dst, domain.DTypeDMControl, domain.RoutePolicyBest)
	for _, frame := range []protocol.DatagramFrame{signed, signed, control} {
		line := []byte(mustDatagramLine(t, frame))
		if !q.Enqueue(datagram.QueuedFrame{
			Peer: frame.Dst, Frame: frame, Class: frame.Class, Line: line, Bytes: len(line),
		}) {
			t.Fatalf("queue refused %s frame of %d bytes", frame.Class, len(line))
		}
	}
	for i, want := range []domain.DatagramClass{domain.DatagramClassControl, domain.DatagramClassBulk, domain.DatagramClassBulk} {
		if item, ok := q.Dequeue(); !ok || item.Class != want {
			t.Fatalf("dispatch %d: got %s (ok=%t), want %s", i, item.Class, ok, want)
		}
	}
}
