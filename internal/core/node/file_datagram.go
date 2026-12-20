package node

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service/filetransfer"
)

func fileDatagramClass(action domain.FileAction) domain.DatagramClass {
	switch action {
	case domain.FileActionChunkResp:
		return domain.DatagramClassBulk
	case domain.FileActionChunkReq, domain.FileActionDownloaded, domain.FileActionDownloadedAck:
		return domain.DatagramClassControl
	default:
		return ""
	}
}

// Registration precedes the handshake and the signed self record. The manager
// itself starts later in Run, so a failed startup must not consume replay slots.
func registerFileDatagrams(types *datagram.TypeRegistry, s *Service) error {
	return types.Register(datagram.TypeRegistration{
		DType:       domain.DTypeFileTransfer,
		Modes:       []domain.DatagramMode{domain.DatagramModeRouted},
		Classes:     []domain.DatagramClass{domain.DatagramClassControl, domain.DatagramClassBulk},
		Payload:     datagram.PayloadSchema{Name: string(domain.DTypeFileTransfer), Version: 1},
		SenderProof: datagram.SenderIndependentOfIngress,
		Authorizer:  datagram.AuthorizerFunc(s.authorizeFileDatagram),
		Handler:     datagram.HandlerFunc(s.handleFileDatagram),
	})
}

var (
	errFileDatagramSource  = errors.New("file_transfer: untrusted source")
	errFileDatagramClass   = errors.New("file_transfer: command and class disagree")
	errFileCommandRejected = errors.New("file_transfer: command rejected")
	errFileCommandFailed   = errors.New("file_transfer: command could not be committed")
)

// The routed signature authenticates the original author even across relays.
// Refuse strangers before replay reservation and before opening the payload.
func (s *Service) authorizeFileDatagram(_ context.Context, delivery datagram.DeliveryContext, _ []byte) datagram.AuthorizationDecision {
	src, ok := delivery.Header().SignedSrc()
	if !ok || s.trust == nil || !s.trust.isTrustedContact(src) {
		s.fileIngress.untrusted.Add(1)
		return datagram.Reject(errFileDatagramSource)
	}
	return datagram.Accept()
}

func (s *Service) handleFileDatagram(ctx context.Context, delivery datagram.DeliveryContext, sealed []byte) datagram.HandlerResult {
	src, ok := delivery.Header().SignedSrc()
	if !ok {
		return datagram.RejectDelivery(errFileDatagramSource)
	}
	if err := ctx.Err(); err != nil {
		return datagram.FailDelivery(err)
	}
	manager, err := s.getFileTransferManager()
	if err != nil {
		return datagram.FailDelivery(err)
	}
	payload, err := directmsg.OpenFileCommandPayload(s.identity, sealed)
	if err != nil {
		s.fileIngress.datagram.decryptFailed.Add(1)
		return datagram.RejectDelivery(err)
	}
	if class := fileDatagramClass(payload.Command); class == "" || class != delivery.Header().Class() {
		s.fileIngress.classMismatch.Add(1)
		return datagram.RejectDelivery(errFileDatagramClass)
	}
	switch s.fileIngress.datagram.apply(manager, src, payload) {
	case filetransfer.CommandAccepted:
		return datagram.AcceptDelivery()
	case filetransfer.CommandRejected:
		return datagram.RejectDelivery(errFileCommandRejected)
	default:
		return datagram.FailDelivery(errFileCommandFailed)
	}
}

// Fixed counters, with no peer, file or transfer identifiers. A mixed transfer
// is attributed to the transport on which each milestone actually arrived.
type fileIngressStats struct {
	legacy, datagram         fileReceiveStats
	untrusted, classMismatch atomic.Uint64
}

type fileReceiveStats struct {
	decryptFailed, rejected, failed, accepted        atomic.Uint64
	firstChunks, firstChunkNS, completed, completeNS atomic.Uint64
}

func (r *fileReceiveStats) apply(m *filetransfer.Manager, src domain.PeerIdentity, payload *domain.FileCommandPayload) filetransfer.CommandResult {
	result := m.HandleObservedFileCommand(src, payload, func(elapsed time.Duration) {
		switch payload.Command {
		case domain.FileActionChunkResp:
			r.firstChunkNS.Add(uint64(elapsed))
			r.firstChunks.Add(1)
		case domain.FileActionDownloadedAck:
			r.completeNS.Add(uint64(elapsed))
			r.completed.Add(1)
		}
	})
	switch result {
	case filetransfer.CommandAccepted:
		r.accepted.Add(1)
	case filetransfer.CommandRejected:
		r.rejected.Add(1)
	default:
		r.failed.Add(1)
	}
	return result
}

func (r *fileReceiveStats) snapshot() map[string]uint64 {
	return map[string]uint64{
		"decrypt_failed": r.decryptFailed.Load(), "accepted": r.accepted.Load(),
		"rejected": r.rejected.Load(), "failed": r.failed.Load(),
		"first_chunks": r.firstChunks.Load(), "first_chunk_ns": r.firstChunkNS.Load(),
		"completed": r.completed.Load(), "completion_ns": r.completeNS.Load(),
	}
}
