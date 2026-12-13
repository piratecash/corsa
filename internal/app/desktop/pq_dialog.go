package desktop

import (
	"context"
	"encoding/json"
	"errors"

	"gioui.org/layout"
	"gioui.org/widget"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/rpc"
)

// pq_dialog.go is the state of the protection dialogs: the confirmation
// before a message goes without the layer (D), before the mark "no PQ until
// keys" is set (G), the release of the contact's requirement (H), and the
// one-time notice after the database migration (I). One is open at a time;
// all of it belongs to the UI goroutine.

// pqDialogKind is which dialog is open. It starts at one so the zero value
// is none.
type pqDialogKind uint8

const (
	pqDialogSendWithoutLayer pqDialogKind = iota + 1
	pqDialogMarkClassic
	pqDialogRelease
	pqDialogUpgrade
)

// pqDialogState is the open dialog and its widgets.
type pqDialogState struct {
	kind domain.Optional[pqDialogKind]
	// peer is the contact the dialog acts on; zero for the upgrade notice.
	peer    domain.PeerIdentity
	send    sendWithoutLayerDialog
	release layerReleaseDialog

	focus      menuFocusState
	list       widget.List
	confirm    widget.Clickable
	cancel     widget.Clickable
	close      widget.Clickable
	ack        widget.Clickable
	dismissTag struct{}
}

func (d *pqDialogState) open(kind pqDialogKind, peer domain.PeerIdentity) {
	d.shut()
	d.kind = domain.Some(kind)
	d.peer = peer
	d.list = widget.List{List: layout.List{Axis: layout.Vertical}}
	d.focus.open(nil)
}

// shut closes the dialog and forgets every answer still on its way to it.
func (d *pqDialogState) shut() {
	d.release.abandon()
	d.kind = domain.None[pqDialogKind]()
	d.peer = domain.PeerIdentity{}
	d.send = sendWithoutLayerDialog{}
	d.release = layerReleaseDialog{generation: d.release.generation}
	d.confirm, d.cancel, d.close, d.ack = widget.Clickable{}, widget.Clickable{}, widget.Clickable{}, widget.Clickable{}
}

func (d *pqDialogState) is(kind pqDialogKind) bool {
	open, ok := d.kind.Get()
	return ok && open == kind
}

// layerReleasePhase is where the release dialog stands. It starts at one so
// the zero value is no phase.
type layerReleasePhase uint8

const (
	layerReleaseLoading layerReleasePhase = iota + 1
	layerReleaseReady
	layerReleaseConfirming
	// layerReleaseStale — the contact's state moved since the preview, or it
	// is no longer required; the author is asked to look again.
	layerReleaseStale
	layerReleaseFailed
)

// layerReleaseGeneration tells an answer to the request in flight from one
// to a request the dialog has since given up on.
type layerReleaseGeneration uint64

// layerReleaseDialog is the release's preview and confirmation. The token is
// a digest of the contact's public state, not a secret: it only lets the
// confirmation refuse a state other than the one previewed.
type layerReleaseDialog struct {
	phase        layerReleasePhase
	preview      *rpc.ContactLayerReleasePreviewDTO
	acknowledged bool
	failure      string
	generation   layerReleaseGeneration
	pending      *layerReleaseRequest
}

type layerReleaseRequest struct {
	generation layerReleaseGeneration
	cancel     context.CancelFunc
	replies    <-chan layerReleaseReply
}

type layerReleaseReply struct {
	generation layerReleaseGeneration
	phase      layerReleasePhase
	preview    *rpc.ContactLayerReleasePreviewDTO
	failure    string
	released   bool
}

// abandon cancels the request in flight; its answer, if it still comes, is
// for a generation the dialog no longer waits for.
func (d *layerReleaseDialog) abandon() {
	if d.pending != nil {
		d.pending.cancel()
		d.pending = nil
	}
	d.generation++
}

func (d *layerReleaseDialog) canConfirm() bool {
	return d.pending == nil && d.phase == layerReleaseReady && d.preview != nil && d.acknowledged
}

// layerReleaseCommands are the window's surface of the release: in-process
// only, so no HTTP caller reaches it whatever the listener's settings.
const (
	layerReleasePreviewCommand = "previewContactLayerReleaseUI"
	layerReleaseConfirmCommand = "confirmContactLayerReleaseUI"
)

// layerReleaseResponseLimit bounds what the window decodes from the table.
const layerReleaseResponseLimit = 4 * 1024

// openLayerReleaseDialog opens the release dialog for peer and asks for the
// preview.
func (w *Window) openLayerReleaseDialog(peer domain.PeerIdentity) {
	w.pq.dialog.open(pqDialogRelease, peer)
	w.startLayerRelease(peer, false)
}

// confirmLayerRelease confirms the previewed release.
func (w *Window) confirmLayerRelease() {
	d := &w.pq.dialog.release
	if !d.canConfirm() {
		return
	}
	w.startLayerRelease(w.pq.dialog.peer, true)
}

// startLayerRelease runs the preview or the confirmation through the command
// table, as the in-process surface the release is offered on.
func (w *Window) startLayerRelease(peer domain.PeerIdentity, confirm bool) {
	d := &w.pq.dialog.release
	token := domain.LayerReleaseToken("")
	if confirm && d.preview != nil {
		token = d.preview.ConfirmToken
	}
	d.abandon()
	d.phase = layerReleaseLoading
	if confirm {
		d.phase = layerReleaseConfirming
	}
	name := layerReleasePreviewCommand
	if confirm {
		name = layerReleaseConfirmCommand
	}
	if w.cmdTable == nil {
		d.phase, d.failure = layerReleaseFailed, w.t("status.pq.failed", "unavailable")
		return
	}
	if policy, exists := w.cmdTable.TransportPolicyFor(name); !exists || policy != rpc.TransportInProcessOnly || !w.beginUIOp() {
		d.phase, d.failure = layerReleaseFailed, w.t("status.pq.failed", "unavailable")
		return
	}
	base, stop := w.uiOpContext()
	ctx, cancel := context.WithTimeout(base, pqRequestTimeout)
	replies := make(chan layerReleaseReply, 1)
	generation := d.generation
	d.pending = &layerReleaseRequest{generation: generation, cancel: func() { cancel(); stop() }, replies: replies}
	table := w.cmdTable
	go func() {
		defer w.endUIOp()
		defer cancel()
		defer stop()
		args := map[string]interface{}{"identity": peer.String()}
		if confirm {
			args["confirm"] = token.String()
		}
		response := table.Execute(rpc.CommandRequest{Name: name, Args: args, Ctx: ctx})
		replies <- w.layerReleaseReplyOf(response, peer, confirm, generation)
		w.invalidate()
	}()
}

// layerReleaseReplyOf reads the table's answer.
func (w *Window) layerReleaseReplyOf(response rpc.CommandResponse, peer domain.PeerIdentity, confirm bool, generation layerReleaseGeneration) layerReleaseReply {
	reply := layerReleaseReply{generation: generation, phase: layerReleaseFailed}
	switch {
	case response.Error != nil && (errors.Is(response.Error, domain.ErrLayerReleasePreviewStale) || errors.Is(response.Error, domain.ErrContactLayerNotRequired)):
		reply.phase = layerReleaseStale
		return reply
	case response.Error != nil:
		reply.failure = w.t("status.pq.failed", response.Error.Error())
		return reply
	case len(response.Data) > layerReleaseResponseLimit:
		reply.failure = w.t("status.pq.failed", "response too large")
		return reply
	}
	if confirm {
		var result rpc.ContactLayerReleaseResultDTO
		if json.Unmarshal(response.Data, &result) != nil || result.Identity != peer || !result.Released {
			reply.failure = w.t("status.pq.failed", "malformed response")
			return reply
		}
		reply.released = true
		return reply
	}
	var preview rpc.ContactLayerReleasePreviewDTO
	if json.Unmarshal(response.Data, &preview) != nil || preview.Identity != peer {
		reply.failure = w.t("status.pq.failed", "malformed response")
		return reply
	}
	reply.phase, reply.preview = layerReleaseReady, &preview
	return reply
}

// pollLayerRelease takes the release's answer, if it came. A confirmed
// release closes the dialog and says so on the contact's status line.
func (w *Window) pollLayerRelease() {
	d := &w.pq.dialog.release
	if d.pending == nil {
		return
	}
	select {
	case reply := <-d.pending.replies:
		d.pending.cancel()
		d.pending = nil
		if reply.generation != d.generation {
			return
		}
		if reply.released {
			peer := w.pq.dialog.peer
			w.pq.dialog.shut()
			if w.router != nil {
				text := w.t("status.pq.released")
				w.router.SetPeerSendStatus(peer, text, text)
			}
			w.noteContactProtectionChanged()
			return
		}
		d.phase, d.preview, d.failure = reply.phase, reply.preview, reply.failure
		d.acknowledged = false
	default:
	}
}
