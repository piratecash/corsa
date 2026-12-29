package desktop

import (
	"image/color"
	"strings"

	"gioui.org/io/event"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/paint"
	"gioui.org/unit"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// pq_layout.go draws the post-quantum protection surfaces: the lines and the
// item the message menu adds, the contact menu's state and items, the queue
// plaque over the composer, and the protection dialogs. What each shows is
// decided in pq_message.go and pq_contact.go.

// pqWaitingColor is the orange of the header caption a waiting queue shares
// with the other things this conversation still owes.
func pqWaitingColor() color.NRGBA { return color.NRGBA{R: 230, G: 176, B: 96, A: 255} }

// pqDialogOpen reports whether a protection dialog covers the window.
func (w *Window) pqDialogOpen() bool { return w.pq.dialog.kind.Present() }

// msgMenuPQAction is the protection item of message's menu, if any.
func (w *Window) msgMenuPQAction(message service.DirectMessage) domain.Optional[pqMessageAction] {
	if w.client.UserBlocks().Contains(w.snap.ActivePeer) {
		return domain.None[pqMessageAction]()
	}
	me := w.snap.MyAddress
	return messagePQAction(message, me, w.contactProtectionView(conversationPeer(message, me)))
}

// peerMenuPQ is the contact menu's protection items for peer, absent until
// its protection has been read or when the window has no backend to change it.
func (w *Window) peerMenuPQ(peer domain.PeerIdentity) domain.Optional[contactPQMenu] {
	view := w.contactProtectionView(peer)
	if view == nil || w.pqBackend() == nil {
		return domain.None[contactPQMenu]()
	}
	return domain.Some(contactPQItems(*view))
}

// openDueNotices opens the database-upgrade notice when it is due and
// nothing else covers the window.
func (w *Window) openDueNotices() {
	if w.pqDialogOpen() || w.consoleModalVisible() || !w.prefs.layeredDeliveryNoticeDue() {
		return
	}
	w.pq.dialog.open(pqDialogUpgrade, domain.PeerIdentity{})
}

// handlePQActions reads the presses of the protection items and the plaque.
func (w *Window) handlePQActions(gtx layout.Context) {
	w.handleMsgMenuPQAction(gtx)
	w.handlePeerMenuPQActions(gtx)
	w.handleQueuePlaqueActions(gtx)
}

func (w *Window) handleMsgMenuPQAction(gtx layout.Context) {
	for w.pq.msgAction.Clicked(gtx) {
		if w.msgContextMsg == nil {
			return
		}
		message := *w.msgContextMsg
		action, offered := w.msgMenuPQAction(message).Get()
		if !offered {
			return
		}
		w.msgContextMsg = nil
		w.openSendWithoutLayerDialog(action, message)
		w.invalidate()
	}
}

func (w *Window) handlePeerMenuPQActions(gtx layout.Context) {
	peer := w.contextMenuPeer
	for w.pq.markItem.Clicked(gtx) {
		menu, ok := w.peerMenuPQ(peer).Get()
		change, marks := menu.mark.Get()
		if !ok || !marks {
			continue
		}
		w.closePeerMenu()
		w.setContactClassicMark(peer, change)
		w.invalidate()
	}
	for w.pq.releaseItem.Clicked(gtx) {
		menu, ok := w.peerMenuPQ(peer).Get()
		if !ok || !menu.release {
			continue
		}
		w.closePeerMenu()
		w.openLayerReleaseDialog(peer)
		w.invalidate()
	}
}

// closePeerMenu closes the contact menu and every sub-view of it.
func (w *Window) closePeerMenu() {
	w.reportConfirm = nil
	w.contextMenuPeer = domain.PeerIdentity{}
	w.showDeleteConfirm = false
	w.showClearChatConfirm = false
	w.showAliasEditor = false
}

func (w *Window) handleQueuePlaqueActions(gtx layout.Context) {
	plaque, shown := w.activeQueuePlaque().Get()
	for w.pq.plaqueSend.Clicked(gtx) {
		head, found := w.activeMessage(plaque.head)
		if shown && plaque.sendOffered && found {
			w.openSendWithoutLayerDialog(pqSendWithoutLayer, head)
		}
	}
	for w.pq.plaqueDetails.Clicked(gtx) {
		head, found := w.activeMessage(plaque.head)
		if !shown || !found {
			continue
		}
		// The head's own menu says why it waits and offers what may be done
		// about it; it opens where the press was, as a menu opened by a
		// pointer does.
		w.msgContextMsg = &head
		w.msgContextPos = w.lastCursorPos
		w.msgMenuFocus.open(&w.pq.plaqueDetails)
		w.invalidate()
	}
}

// activeQueuePlaque is the plaque of the open conversation, if any waits.
func (w *Window) activeQueuePlaque() domain.Optional[queuePlaqueState] {
	peer := w.snap.ActivePeer
	if peer.IsZero() {
		return domain.None[queuePlaqueState]()
	}
	return queuePlaque(w.snap.ActiveMessages, w.snap.MyAddress, w.contactProtectionView(peer))
}

// activeMessage finds id among the open conversation's messages.
func (w *Window) activeMessage(id domain.MessageID) (service.DirectMessage, bool) {
	for _, message := range w.snap.ActiveMessages {
		if domain.MessageID(message.ID) == id {
			return message, true
		}
	}
	return service.DirectMessage{}, false
}

// queueWaitingCaption is the header's word on a queue held for the key, or
// "" when nothing waits.
func (w *Window) queueWaitingCaption(peer domain.PeerIdentity) string {
	if peer != w.snap.ActivePeer || !w.activeQueuePlaque().Present() {
		return ""
	}
	return w.t("chat.queue_waiting_pq")
}

// msgMenuProtectionNotes is the lines under the message menu's protection
// block: why the message waits or was settled, why it went without the
// layer, a key conflict, a file's own transfer. Read, never pressed.
func (w *Window) msgMenuProtectionNotes(gtx layout.Context, message service.DirectMessage) layout.Dimensions {
	me := w.snap.MyAddress
	notes := messageProtectionNotes(message, me, w.contactProtectionView(conversationPeer(message, me)))
	rows := make([]layout.FlexChild, 0, len(notes)+2)
	if !message.Timestamp.IsZero() {
		author := w.peerDisplayName(message.Sender)
		if message.Sender == me {
			author = w.t("chat.you_label")
		}
		rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, author+" · "+message.Timestamp.Local().Format(chatTimestampLayout))
			label.Color = ui.MessageAuthorColor(message.Sender == me)
			return inkAlignedLabel(gtx, label)
		}), layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := w.chatAddressLabel(conversationPeer(message, me).String())
			return inkAlignedLabel(leftToRight(gtx), label)
		}))
	}
	if len(rows) == 0 && len(notes) == 0 {
		return layout.Dimensions{}
	}
	for _, key := range notes {
		rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Top: unit.Dp(4)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				label := material.Caption(w.theme, w.t(key))
				label.Color = contextMenuHeaderColor()
				return inkAlignedLabel(gtx, label)
			})
		}))
	}
	return layout.Inset{
		Left: unit.Dp(contextMenuHeaderSideDp), Right: unit.Dp(contextMenuHeaderSideDp), Bottom: unit.Dp(4),
	}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, rows...)
	})
}

// msgMenuPQItem is the message menu's protection item, or nothing.
func (w *Window) msgMenuPQItem(gtx layout.Context) layout.Dimensions {
	if w.msgContextMsg == nil {
		return layout.Dimensions{}
	}
	action, offered := w.msgMenuPQAction(*w.msgContextMsg).Get()
	if !offered {
		return layout.Dimensions{}
	}
	return layout.Inset{Top: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return w.contextMenuItem(gtx, &w.pq.msgAction, w.t(pqActionItems[action]), contextMenuItemColor())
	})
}

// msgMenuPQTag is the protection item's focus target, nil when it is not
// drawn — the same rule msgMenuPQItem applies.
func (w *Window) msgMenuPQTag() event.Tag {
	if w.msgContextMsg == nil || !w.msgMenuPQAction(*w.msgContextMsg).Present() {
		return nil
	}
	return &w.pq.msgAction
}

// peerMenuProtectionLines is the contact's protection state under the
// contact menu's header.
func (w *Window) peerMenuProtectionLines(gtx layout.Context) layout.Dimensions {
	view := w.contactProtectionView(w.contextMenuPeer)
	if view == nil {
		return layout.Dimensions{}
	}
	lines := contactProtectionLines(*view)
	if view.KeyVerified {
		lines = append(lines, pqContactLine{key: "pq.release.key_verified"})
	}
	if len(lines) == 0 {
		return layout.Dimensions{}
	}
	rows := make([]layout.FlexChild, 0, len(lines))
	for _, line := range lines {
		rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, w.t(line.key, line.args...))
			if isMobile {
				label.TextSize = 14
			}
			label.Color = contextMenuItemColor()
			verified := isMobile && line.key == "pq.release.key_verified"
			if line.hint || verified {
				label.Color = contextMenuHeaderColor()
			}
			return layout.Inset{Top: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				if verified {
					return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(5)}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions { return menuVerified.layout(gtx, 15, menuGreen) }),
						layout.Flexed(1, func(gtx layout.Context) layout.Dimensions { return inkAlignedLabel(gtx, label) }))
				}
				return inkAlignedLabel(gtx, label)
			})
		}))
	}
	return layout.Inset{
		Left: unit.Dp(contextMenuHeaderSideDp), Right: unit.Dp(contextMenuHeaderSideDp), Bottom: unit.Dp(4),
	}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, rows...)
	})
}

// peerMenuMarkTag and peerMenuReleaseTag are the focus targets of the
// contact menu's protection items, nil when the item is not drawn.
func (w *Window) peerMenuMarkTag() event.Tag {
	if menu, ok := w.peerMenuPQ(w.contextMenuPeer).Get(); ok && menu.mark.Present() {
		return &w.pq.markItem
	}
	return nil
}

func (w *Window) peerMenuReleaseTag() event.Tag {
	if menu, ok := w.peerMenuPQ(w.contextMenuPeer).Get(); ok && menu.release {
		return &w.pq.releaseItem
	}
	return nil
}

func (w *Window) peerMenuMarkItem(gtx layout.Context) layout.Dimensions {
	menu, ok := w.peerMenuPQ(w.contextMenuPeer).Get()
	change, marks := menu.mark.Get()
	if !ok || !marks {
		return layout.Dimensions{}
	}
	return layout.Inset{Top: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return w.peerAction(gtx, &w.pq.markItem, w.t(pqMarkItems[change]), contextMenuItemColor(), menuLock)
	})
}

func (w *Window) peerMenuReleaseItem(gtx layout.Context) layout.Dimensions {
	menu, ok := w.peerMenuPQ(w.contextMenuPeer).Get()
	if !ok || !menu.release {
		return layout.Dimensions{}
	}
	return layout.Inset{Top: unit.Dp(2)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return w.peerAction(gtx, &w.pq.releaseItem, w.t("context.pq_release"), contextMenuItemColor(), menuUnlock)
	})
}

// layoutQueuePlaque is the plaque over the composer while the open
// conversation's messages wait for the recipient's key: what holds them,
// and the two things the author may do — send the head without the layer,
// or open its menu for the reason. Under require_layered it says that
// sending without the layer is off, and offers nothing.
func (w *Window) layoutQueuePlaque(gtx layout.Context) layout.Dimensions {
	plaque, shown := w.activeQueuePlaque().Get()
	if !shown {
		return layout.Dimensions{}
	}
	text := w.t("chat.pq_plaque")
	if plaque.sendingOff {
		text = w.t("chat.pq_plaque.disabled")
	}
	label := material.Caption(w.theme, text)
	label.Color = pqWaitingColor()
	button := func(btn *widget.Clickable, title string, variant ui.ButtonVariant) layout.Widget {
		style := w.kit().TextButton(btn, title, variant)
		style.Inset = layout.Inset{Top: 2, Bottom: 2, Left: 6, Right: 6}
		return style.Layout
	}
	var actions []layout.Widget
	if !plaque.sendingOff {
		if plaque.sendOffered {
			actions = append(actions, button(&w.pq.plaqueSend, w.t("context.send_without_pq"), ui.ButtonPrimary))
		}
		actions = append(actions, button(&w.pq.plaqueDetails, w.t("chat.pq_plaque.details"), ui.ButtonSecondary))
	}
	return layoutComposerNotice(gtx, color.NRGBA{R: 52, G: 44, B: 30, A: 255}, func(gtx layout.Context) layout.Dimensions {
		if len(actions) == 0 {
			return label.Layout(gtx)
		}
		// Keep the actions together below the notice when side by side
		// would squeeze the explanation into a column of single words.
		measure := gtx
		measure.Constraints.Min.X = 0
		m := op.Record(gtx.Ops)
		dims := ui.WrapActions(measure, 4, actions...)
		draw := m.Stop()
		controls := layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			draw.Add(gtx.Ops)
			return dims
		})
		m = op.Record(gtx.Ops)
		labelWidth := label.Layout(measure).Size.X
		m.Stop()
		if labelWidth+gtx.Dp(4)+dims.Size.X > gtx.Constraints.Max.X {
			return layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(4)}.Layout(gtx,
				layout.Rigid(label.Layout), controls)
		}
		return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(4)}.Layout(gtx,
			layout.Flexed(1, label.Layout), controls)
	})
}

// dismissPQDialog closes the open dialog without its action. The upgrade
// notice counts as shown however it is closed: it was on screen.
func (w *Window) dismissPQDialog() {
	if w.pq.dialog.is(pqDialogUpgrade) {
		w.acknowledgeUpgradeNotice()
	}
	w.pq.dialog.shut()
	w.invalidate()
}

// acknowledgeUpgradeNotice records that the notice was shown.
func (w *Window) acknowledgeUpgradeNotice() {
	if w.prefs == nil {
		return
	}
	w.prefs.markLayeredDeliveryNoticeShown()
	if err := w.prefs.Save(); err != nil {
		log.Warn().Err(err).Msg("layered_delivery_notice_save_failed")
	}
}

// pqDialogItems is the open dialog's focusable widgets, in drawing order.
func (w *Window) pqDialogItems(kind pqDialogKind) []event.Tag {
	d := &w.pq.dialog
	switch kind {
	case pqDialogUpgrade:
		return []event.Tag{&d.confirm}
	case pqDialogRelease:
		if d.release.canConfirm() {
			return []event.Tag{&d.ack, &d.confirm, &d.cancel}
		}
		if d.release.phase == layerReleaseReady {
			return []event.Tag{&d.ack, &d.cancel}
		}
		return []event.Tag{&d.cancel}
	default:
		return []event.Tag{&d.confirm, &d.cancel}
	}
}

// layoutPQDialog draws the open protection dialog, if any, and reads its
// presses.
func (w *Window) layoutPQDialog(gtx layout.Context) layout.Dimensions {
	kind, open := w.pq.dialog.kind.Get()
	if !open {
		return layout.Dimensions{}
	}
	d := &w.pq.dialog
	if kind == pqDialogRelease {
		w.pollLayerRelease()
		if !w.pqDialogOpen() {
			return layout.Dimensions{}
		}
	}
	if d.focus.drive(gtx, w.pqDialogItems(kind), menuNavKeys{Tab: true}) {
		w.dismissPQDialog()
		return layout.Dimensions{}
	}
	if w.handlePQDialogPresses(gtx, kind) {
		return layout.Dimensions{}
	}
	return w.kit().Modal(gtx, ui.Modal{
		Title:        w.pqDialogTitle(kind),
		CloseHint:    w.t("pq.cancel"),
		Close:        &d.close,
		DismissTag:   &d.dismissTag,
		Dismiss:      w.dismissPQDialog,
		CornerRadius: unit.Dp(ui.ModalCardRadiusDp),
		Sizing:       ui.ModalSizingContent,
		Compact:      w.isCompactLayout(gtx),
		Content: func(gtx layout.Context) layout.Dimensions {
			list := material.List(w.theme, &d.list)
			return list.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
				return layout.Inset{Left: unit.Dp(16), Right: unit.Dp(16), Bottom: unit.Dp(12)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					return w.layoutPQDialogBody(gtx, kind)
				})
			})
		},
		Footer: func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Left: unit.Dp(16), Right: unit.Dp(16), Bottom: unit.Dp(14)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return w.layoutPQDialogButtons(gtx, kind)
			})
		},
	})
}

// handlePQDialogPresses carries out the dialog's buttons. Reports whether
// the dialog closed.
func (w *Window) handlePQDialogPresses(gtx layout.Context, kind pqDialogKind) bool {
	d := &w.pq.dialog
	for d.close.Clicked(gtx) {
		w.dismissPQDialog()
		return true
	}
	for d.cancel.Clicked(gtx) {
		w.dismissPQDialog()
		return true
	}
	for d.ack.Clicked(gtx) {
		if d.release.phase == layerReleaseReady && d.release.pending == nil {
			d.release.acknowledged = !d.release.acknowledged
		}
	}
	for d.confirm.Clicked(gtx) {
		switch kind {
		case pqDialogSendWithoutLayer:
			send := d.send
			w.pq.dialog.shut()
			w.confirmSendWithoutLayer(send)
			return true
		case pqDialogMarkClassic:
			peer := d.peer
			w.pq.dialog.shut()
			w.confirmContactClassicMark(peer)
			return true
		case pqDialogRelease:
			w.confirmLayerRelease()
		case pqDialogUpgrade:
			w.dismissPQDialog()
			return true
		}
	}
	return false
}

// pqDialogTitle is the open dialog's title.
func (w *Window) pqDialogTitle(kind pqDialogKind) string {
	switch kind {
	case pqDialogSendWithoutLayer:
		if w.pq.dialog.send.messages > 1 {
			return w.tCount("pq.send.title_batch", w.pq.dialog.send.messages)
		}
		return w.t("pq.send.title")
	case pqDialogMarkClassic:
		return w.t("pq.mark.title")
	case pqDialogRelease:
		return w.t("pq.release.title")
	default:
		return w.t("upgrade.title")
	}
}

// pqDialogParagraphs is the open dialog's text, paragraph by paragraph.
func (w *Window) pqDialogParagraphs(kind pqDialogKind) []string {
	d := &w.pq.dialog
	switch kind {
	case pqDialogSendWithoutLayer:
		body := w.t("pq.send.body")
		if d.send.messages > 1 {
			body = w.t("pq.send.body_batch")
		}
		paragraphs := []string{body}
		if d.send.downgraded {
			paragraphs = append(paragraphs, w.t("pq.send.downgraded"))
		}
		return paragraphs
	case pqDialogMarkClassic:
		return []string{w.t("pq.mark.body")}
	case pqDialogRelease:
		var paragraphs []string
		if preview := d.release.preview; preview != nil {
			parts := []string{w.t("pq.release.since", int(preview.RequiredSince))}
			if preview.KeyVerified {
				parts = append(parts, w.t("pq.release.key_verified"))
			}
			parts = append(parts, w.t("pq.release.conflicts", int(preview.KeyConflicts)))
			paragraphs = append(paragraphs, strings.Join(parts, " · "))
		}
		return append(paragraphs, w.t("pq.release.body"))
	default:
		return []string{w.t("upgrade.body"), w.t("upgrade.downgrade")}
	}
}

func (w *Window) layoutPQDialogBody(gtx layout.Context, kind pqDialogKind) layout.Dimensions {
	d := &w.pq.dialog
	paragraphs := w.pqDialogParagraphs(kind)
	children := make([]layout.FlexChild, 0, 2*len(paragraphs)+2)
	for i, paragraph := range paragraphs {
		if i > 0 {
			children = append(children, layout.Rigid(layout.Spacer{Height: unit.Dp(10)}.Layout))
		}
		children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := material.Label(w.theme, unit.Sp(13), paragraph)
			label.Color = contextMenuItemColor()
			return label.Layout(gtx)
		}))
	}
	if kind == pqDialogRelease {
		children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.layoutLayerReleaseState(gtx, &d.release)
		}))
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx, children...)
}

// layoutLayerReleaseState is the release dialog's checkbox once the preview
// is in, and its word on a stale or failed request.
func (w *Window) layoutLayerReleaseState(gtx layout.Context, release *layerReleaseDialog) layout.Dimensions {
	var line string
	switch release.phase {
	case layerReleaseStale:
		line = w.t("pq.release.stale")
	case layerReleaseFailed:
		line = release.failure
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			if release.phase != layerReleaseReady {
				return layout.Dimensions{}
			}
			return layout.Inset{Top: unit.Dp(12)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return w.kit().Checkbox(gtx, &w.pq.dialog.ack, ui.Checkbox{Label: w.t("pq.release.ack"), Checked: release.acknowledged, Check: w.checkIcon})
			})
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			if line == "" {
				return layout.Dimensions{}
			}
			return layout.Inset{Top: unit.Dp(10)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				label := material.Label(w.theme, unit.Sp(13), line)
				label.Color = pqWaitingColor()
				return label.Layout(gtx)
			})
		}),
	)
}

// pqDialogConfirmLabel is the open dialog's action button, absent for one
// that has none to offer.
func (w *Window) pqDialogConfirmLabel(kind pqDialogKind) string {
	switch kind {
	case pqDialogSendWithoutLayer:
		return w.t("context.send_without_pq")
	case pqDialogMarkClassic:
		return w.t("pq.mark.confirm")
	case pqDialogRelease:
		return w.t("pq.release.confirm")
	default:
		return w.t("upgrade.ok")
	}
}

func (w *Window) layoutPQDialogButtons(gtx layout.Context, kind pqDialogKind) layout.Dimensions {
	d := &w.pq.dialog
	confirm := func(gtx layout.Context) layout.Dimensions {
		enabled := kind != pqDialogRelease || d.release.canConfirm()
		if kind == pqDialogRelease && d.release.phase != layerReleaseReady && d.release.phase != layerReleaseConfirming {
			return layout.Dimensions{}
		}
		if !enabled {
			gtx = gtx.Disabled()
			opacity := paint.PushOpacity(gtx.Ops, ui.DimmedAlpha)
			defer opacity.Pop()
		}
		return w.kit().ModalActionButton(gtx, &d.confirm, nil, w.pqDialogConfirmLabel(kind), enabled)
	}
	if kind == pqDialogUpgrade {
		return confirm(gtx)
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(confirm),
		layout.Rigid(layout.Spacer{Height: unit.Dp(6)}.Layout),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.kit().ModalActionButton(gtx, &d.cancel, nil, w.t("pq.cancel"), false)
		}),
	)
}
