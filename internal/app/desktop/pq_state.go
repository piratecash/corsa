package desktop

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"gioui.org/layout"
	"gioui.org/widget"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/service"
)

// pq_state.go is the window's side of the contact's post-quantum protection:
// the contact's protection as last read, the reads that refresh it, and the
// author's explicit choices — send without the layer, resend without it, the
// mark "no PQ until keys". See docs/ui.md, "Post-quantum protection".
//
// Ownership: everything in pqWindowState but revision belongs to the UI
// goroutine. Reads and actions run on their own goroutines through the
// UI-op gate and hand their result back over results, which the frame
// drains; they never touch the state themselves.

// pqRequestTimeout bounds one read of the contact's protection or one
// choice of the author: each is a few rows of the state database.
const pqRequestTimeout = 10 * time.Second

// pqResultSlots is the room of the result channel. Reads are deduplicated
// per contact, and at most a few contacts are asked about at once — the open
// conversation and an open menu's.
const pqResultSlots = 16

// pqBackend is what the window asks and tells about a contact's protection.
// *service.DesktopClient implements it; a window without a client has none,
// and shows no protection state and offers no choice.
type pqBackend interface {
	ContactProtection(ctx context.Context, peer domain.PeerIdentity) (service.ContactProtectionView, error)
	SendWaitingWithoutLayer(ctx context.Context, peer domain.PeerIdentity, through domain.MessageID) (int, error)
	MarkContactClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error
	ClearContactClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error
}

// pqResender resends a message without the layer. *service.DMRouter
// implements it.
type pqResender interface {
	ResendWithoutLayer(peer domain.PeerIdentity, original domain.MessageID) error
}

// contactProtectionRead is one read's answer, handed back to the frame.
type contactProtectionRead struct {
	peer domain.PeerIdentity
	view service.ContactProtectionView
	err  error
}

// pqActiveKey is what the open conversation's protection was last read for:
// a change in the contact or in how many of its messages wait or were
// settled means the read is out of date.
type pqActiveKey struct {
	peer          domain.PeerIdentity
	waiting       int
	undeliverable int
	revision      uint64
}

// pqWindowState is the protection state the window draws from.
type pqWindowState struct {
	// views is each contact's protection as last read. A contact missing
	// from it has not been read yet, and nothing is shown or offered for it.
	views map[domain.PeerIdentity]service.ContactProtectionView
	// reading marks contacts with a read in flight, so a frame that asks
	// again does not start a second one.
	reading map[domain.PeerIdentity]bool
	results chan contactProtectionRead
	// revision is bumped from any goroutine when a contact's protection
	// changed outside the window — a choice completed, the mark ended by
	// itself — and every view is read again on the next frame.
	revision atomic.Uint64
	// seenRevision is the revision the cached views were read at.
	seenRevision uint64
	active       pqActiveKey
	// menuPeer and menuMessage are what the open menus were read for, so a
	// menu reads its contact once per opening.
	menuPeer    domain.PeerIdentity
	menuMessage domain.MessageRef

	// msgAction is the message menu's protection item.
	msgAction widget.Clickable
	// markItem and releaseItem are the contact menu's protection items.
	markItem    widget.Clickable
	releaseItem widget.Clickable
	// plaqueSend and plaqueDetails are the queue plaque's buttons.
	plaqueSend    widget.Clickable
	plaqueDetails widget.Clickable

	dialog pqDialogState
}

// ensure creates the maps and the result channel on first use, so a window
// built without them — a test's — reads and writes the state safely.
func (s *pqWindowState) ensure() {
	if s.views == nil {
		s.views = map[domain.PeerIdentity]service.ContactProtectionView{}
	}
	if s.reading == nil {
		s.reading = map[domain.PeerIdentity]bool{}
	}
	if s.results == nil {
		s.results = make(chan contactProtectionRead, pqResultSlots)
	}
}

// pqBackend is the window's backend, nil when it has no client.
func (w *Window) pqBackend() pqBackend {
	if w.pqSource != nil {
		return w.pqSource
	}
	if w.client == nil {
		return nil
	}
	return w.client
}

// pqResender is the window's resender, nil when it has no router.
func (w *Window) pqResender() pqResender {
	if w.router == nil {
		return nil
	}
	return w.router
}

// contactProtectionView is peer's protection as last read, nil before the
// first read.
func (w *Window) contactProtectionView(peer domain.PeerIdentity) *service.ContactProtectionView {
	view, ok := w.pq.views[peer]
	if !ok {
		return nil
	}
	return &view
}

// syncContactProtection runs once per frame: it takes the answers that came
// back, and starts the reads the screen needs — the open conversation's when
// its waiting or settled messages changed, an opening menu's contact, and
// every cached contact after a change made elsewhere.
func (w *Window) syncContactProtection() {
	w.pq.ensure()
	w.drainContactProtectionReads()
	if revision := w.pq.revision.Load(); revision != w.pq.seenRevision {
		w.pq.seenRevision = revision
		for peer := range w.pq.views {
			w.readContactProtection(peer)
		}
	}
	if key := w.activeProtectionKey(); key != w.pq.active {
		w.pq.active = key
		if !key.peer.IsZero() {
			w.readContactProtection(key.peer)
		}
	}
	w.readOpeningMenus()
}

// readOpeningMenus reads the contact of a menu that has just opened, so the
// menu shows the protection as it is now rather than as of the last read.
func (w *Window) readOpeningMenus() {
	if w.contextMenuPeer != w.pq.menuPeer {
		w.pq.menuPeer = w.contextMenuPeer
		if !w.contextMenuPeer.IsZero() {
			w.readContactProtection(w.contextMenuPeer)
		}
	}
	var opened domain.MessageRef
	if w.msgContextMsg != nil {
		opened = messageRef(*w.msgContextMsg)
	}
	if opened == w.pq.menuMessage {
		return
	}
	w.pq.menuMessage = opened
	if w.msgContextMsg != nil {
		w.readContactProtection(conversationPeer(*w.msgContextMsg, w.snap.MyAddress))
	}
}

// activeProtectionKey is the open conversation's key for this frame.
func (w *Window) activeProtectionKey() pqActiveKey {
	key := pqActiveKey{peer: w.snap.ActivePeer, revision: w.pq.seenRevision}
	for _, message := range w.snap.ActiveMessages {
		if message.Sender != w.snap.MyAddress {
			continue
		}
		switch domain.DeliveryStatus(message.ReceiptStatus) {
		case domain.DeliveryStatusAwaitingKey:
			key.waiting++
		case domain.DeliveryStatusUndeliverable:
			key.undeliverable++
		}
	}
	return key
}

// readContactProtection starts a read of peer's protection unless one is in
// flight.
func (w *Window) readContactProtection(peer domain.PeerIdentity) {
	backend := w.pqBackend()
	if backend == nil || peer.IsZero() || w.pq.reading[peer] || !w.beginUIOp() {
		return
	}
	w.pq.reading[peer] = true
	results, stop := w.pq.results, w.uiStop()
	go func() {
		defer w.endUIOp()
		base, cancel := w.uiOpContext()
		defer cancel()
		ctx, timeout := context.WithTimeout(base, pqRequestTimeout)
		defer timeout()
		view, err := backend.ContactProtection(ctx, peer)
		select {
		case results <- contactProtectionRead{peer: peer, view: view, err: err}:
		case <-stop:
			return
		}
		w.invalidate()
	}()
}

// drainContactProtectionReads takes every answer that came back. A failed
// read keeps the last good view: an error in the state database says nothing
// new about the contact.
func (w *Window) drainContactProtectionReads() {
	for {
		select {
		case read := <-w.pq.results:
			delete(w.pq.reading, read.peer)
			if read.err != nil {
				log.Warn().Err(read.err).Str("peer", read.peer.String()).Msg("contact_protection_read_failed")
				continue
			}
			w.pq.views[read.peer] = read.view
		default:
			return
		}
	}
}

// noteContactProtectionChanged marks every cached view out of date. Safe
// from any goroutine.
func (w *Window) noteContactProtectionChanged() {
	w.pq.revision.Add(1)
	w.invalidate()
}

// handleContactClassicMarkEnded is the ebus subscriber told that the mark
// "no PQ until keys" ended by itself: the contact published its layer key.
// Runs on the subscriber goroutine and touches only the thread-safe router
// surface and the revision.
func (w *Window) handleContactClassicMarkEnded(peer domain.PeerIdentity) {
	if w.router != nil {
		text := w.t("status.pq.mark_ended")
		w.router.SetPeerSendStatus(peer, text, text)
	}
	w.noteContactProtectionChanged()
}

// subscribeContactProtection registers the window's protection subscribers.
func (w *Window) subscribeContactProtection(bus *ebus.Bus) {
	bus.Subscribe(ebus.TopicContactClassicMarkEnded, func(peer domain.PeerIdentity) {
		w.handleContactClassicMarkEnded(peer)
	})
}

// runPQChoice runs one of the author's choices off the UI goroutine and
// writes its outcome to peer's status line: success on success, the
// failure's sentence otherwise; an empty success leaves the line alone. Every cached view is read again after it.
func (w *Window) runPQChoice(peer domain.PeerIdentity, success string, choice func(ctx context.Context) error) {
	if !w.beginUIOp() {
		return
	}
	go func() {
		defer w.endUIOp()
		base, cancel := w.uiOpContext()
		defer cancel()
		ctx, timeout := context.WithTimeout(base, pqRequestTimeout)
		defer timeout()
		text := success
		if err := choice(ctx); err != nil {
			log.Warn().Err(err).Str("peer", peer.String()).Msg("pq_choice_failed")
			text = w.pqChoiceFailure(err)
		}
		if w.router != nil && text != "" {
			w.router.SetPeerSendStatus(peer, text, text)
		}
		w.noteContactProtectionChanged()
	}()
}

// pqChoiceFailure is the status line for a choice the node refused.
func (w *Window) pqChoiceFailure(err error) string {
	switch {
	case errors.Is(err, domain.ErrSendWithoutLayerRefused):
		return w.t("chat.pq_plaque.disabled")
	case errors.Is(err, domain.ErrLayerReleasePreviewStale):
		return w.t("pq.release.stale")
	default:
		return w.t("status.pq.failed", err.Error())
	}
}

// openSendWithoutLayerDialog asks before action on message.
func (w *Window) openSendWithoutLayerDialog(action pqMessageAction, message service.DirectMessage) {
	view := w.contactProtectionView(message.Recipient)
	w.pq.dialog.open(pqDialogSendWithoutLayer, message.Recipient)
	w.pq.dialog.send = newSendWithoutLayerDialog(action, message, view)
}

// confirmSendWithoutLayer carries out the confirmed dialog.
func (w *Window) confirmSendWithoutLayer(dialog sendWithoutLayerDialog) {
	if w.needsPlayTerms() {
		w.promptPlayTerms(func(layout.Context) {
			if w.snap.ActivePeer == dialog.peer {
				w.confirmSendWithoutLayer(dialog)
			}
		})
		return
	}
	success := w.t("status.pq.sent_without")
	if dialog.action == pqResendWithoutLayer {
		resender := w.pqResender()
		if resender == nil {
			return
		}
		w.runPQChoice(dialog.peer, success, func(context.Context) error {
			return resender.ResendWithoutLayer(dialog.peer, dialog.through)
		})
		return
	}
	backend := w.pqBackend()
	if backend == nil {
		return
	}
	w.runPQChoice(dialog.peer, success, func(ctx context.Context) error {
		_, err := backend.SendWaitingWithoutLayer(ctx, dialog.peer, dialog.through)
		return err
	})
}

// setContactClassicMark sets or takes back the mark "no PQ until keys".
// Setting it asks first; taking it back does not — it only makes the
// author's messages wait for the key again.
func (w *Window) setContactClassicMark(peer domain.PeerIdentity, change pqMarkChange) {
	backend := w.pqBackend()
	if backend == nil {
		return
	}
	if change == pqMarkClassic {
		w.pq.dialog.open(pqDialogMarkClassic, peer)
		return
	}
	w.runPQChoice(peer, "", func(ctx context.Context) error {
		return backend.ClearContactClassicUntilKeys(ctx, peer)
	})
}

// confirmContactClassicMark sets the mark the dialog asked about.
func (w *Window) confirmContactClassicMark(peer domain.PeerIdentity) {
	backend := w.pqBackend()
	if backend == nil {
		return
	}
	w.runPQChoice(peer, "", func(ctx context.Context) error {
		return backend.MarkContactClassicUntilKeys(ctx, peer)
	})
}
