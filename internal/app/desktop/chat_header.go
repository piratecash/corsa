package desktop

import (
	"image"
	"image/color"

	"gioui.org/font"
	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/text"
	"gioui.org/unit"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
)

const chatHeaderInset = unit.Dp(4)

func (w *Window) layoutDesktopChatHeader(gtx layout.Context) layout.Dimensions {
	if w.snap.ActivePeer.IsZero() {
		return layout.Dimensions{}
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Top: chatHeaderInset, Left: unit.Dp(8)}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return w.layoutChatHeader(gtx, false)
			})
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			size := image.Pt(gtx.Constraints.Max.X, min(gtx.Dp(1), gtx.Constraints.Max.Y))
			paint.FillShape(gtx.Ops, color.NRGBA{R: 41, G: 53, B: 68, A: 255}, clip.Rect{Max: size}.Op())
			return layout.Dimensions{Size: size}
		}),
	)
}

func (w *Window) layoutChatHeader(gtx layout.Context, compact bool) layout.Dimensions {
	peer := w.snap.ActivePeer
	if peer.IsZero() {
		return layout.Dimensions{}
	}
	// Never carry an activation across a change of active peer.
	if w.chatProtectionButton.Clicked(gtx) && w.chatIdentityPeer == peer {
		w.noteChatHeaderActivation(gtx, &w.chatProtectionButton)
		w.openPeerMenuFrom(gtx, peer, w.menuAnchorForClick(&w.chatProtectionButton, gtx), &w.chatProtectionButton)
	}
	w.chatIdentityPeer = peer
	name := w.peerDisplayName(peer)
	status := w.snap.NodeStatus
	presence := w.contactPresenceDescription(gtx.Now, status, peer, false)
	return layout.Inset{Bottom: chatHeaderInset}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				children := make([]layout.FlexChild, 0, 4)
				if compact {
					children = append(children, layout.Rigid(w.layoutChatBackButton))
				}
				children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					side := gtx.Dp(38)
					defer clip.Rect{Max: image.Pt(side, side)}.Push(gtx.Ops).Pop()
					semantic.DescriptionOp(presence).Add(gtx.Ops)
					return w.layoutContactPresenceAvatar(gtx, status, peer)
				}), layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(2)}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							title := name
							if gtx.Constraints.Max.X < gtx.Sp(136) && w.prefs.Alias(peer) == "" {
								// The adjacent ID already shows both ends of the address.
								title = w.t("chat.title")
							}
							label := material.Label(w.theme, 15, title)
							label.Color = color.NRGBA{R: 232, G: 239, B: 250, A: 255}
							label.Font.Weight = font.Bold
							label.MaxLines = 1
							label.WrapPolicy = text.WrapGraphemes
							return label.Layout(directedByContent(gtx, title))
						}),
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							label := material.Caption(w.theme, presence)
							label.MaxLines = 1
							label.Color = ui.MessageStatusColor()
							if w.client.UserBlocks().Contains(peer) {
								label.Color = blockedTint
							}
							return label.Layout(gtx)
						}))
				}), layout.Rigid(w.layoutChatIdentity))
				return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(6)}.Layout(gtx, children...)
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions { return w.layoutPendingDeletesCaption(gtx, peer) }),
		)
	})
}

// The badge describes this contact's PQ key. Only the envelope mark can
// describe the actual layers of an individual message.
func (w *Window) chatProtectionBadge() (string, string) {
	view := w.contactProtectionView(w.snap.ActivePeer)
	if view == nil {
		return "PQ ?", w.t("chat.protection.unknown")
	}
	switch {
	case view.KeyConflicts > 0:
		return "PQ !", w.t("contact.pq.key_conflicts", int(view.KeyConflicts))
	case view.Downgraded:
		return "PQ !", w.t("contact.pq.downgraded")
	case view.ClassicUntilKeys:
		return "PQ –", w.t("contact.pq.classic_until_keys")
	case len(view.Queue) > 0:
		return "PQ …", w.t("chat.status.awaiting_key")
	case view.KeyVerified:
		return "PQ", w.t("pq.release.key_verified")
	}
	return "PQ ?", w.t("chat.protection.unknown")
}

// The menu and QR panel restore keyboard focus to their trigger. After a
// pointer activation, keep that tab position without a persistent highlight.
func (w *Window) noteChatHeaderActivation(gtx layout.Context, trigger *widget.Clickable) {
	w.chatPointerReturn = nil
	if pointerClickedThisFrame(trigger, gtx) {
		w.chatPointerReturn = trigger
	}
}

func (w *Window) layoutChatIdentity(gtx layout.Context) layout.Dimensions {
	if trigger := w.chatPointerReturn; trigger != nil && !w.identityPanelVisible && w.contextMenuPeer.IsZero() {
		focus := &w.peerMenuFocus
		if trigger == &w.chatIdentityButton {
			focus = &w.identityPanelFocus
		}
		if !focus.held && !focus.verify && !gtx.Focused(trigger) {
			w.chatPointerReturn = nil
		}
	}
	return w.kit().SplitButton(leftToRight(gtx), &w.chatProtectionButton, &w.chatIdentityButton, w.chatPointerReturn == nil,
		w.layoutChatProtection, w.layoutChatIDButton)
}

func (w *Window) layoutChatProtection(gtx layout.Context) layout.Dimensions {
	tag, description := w.chatProtectionBadge()
	tint := ui.MessageStatusColor()
	if tag == "PQ !" || tag == "PQ …" {
		tint = pqWaitingColor()
	}
	semantic.DescriptionOp("PQ · " + description).Add(gtx.Ops)
	dims := layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Inset{Left: 9, Right: 9}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, tag)
			label.Color = tint
			label.MaxLines = 1
			if tag != "PQ" {
				return label.Layout(leftToRight(gtx))
			}
			return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(4)}.Layout(gtx,
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return ui.Icon(gtx, w.shieldIcon, 17, tint)
				}),
				layout.Rigid(label.Layout))
		})
	})
	w.recordMenuButtonRect(&w.chatProtectionButton, gtx, dims)
	return dims
}

func (w *Window) layoutChatBackButton(gtx layout.Context) layout.Dimensions {
	return w.kit().SquareIconButton(gtx, &w.compactBackBtn, w.chevronLeftIcon, w.t("chat.back"))
}

// Keep the full identifier on one line whenever it fits. Measure the actual
// typeface at the current font scale, without laying out the button twice.
func (w *Window) chatHeaderIDLabel(gtx layout.Context, id string) material.LabelStyle {
	measure := leftToRight(gtx)
	measure.Constraints = layout.Constraints{Max: image.Pt(1<<20, 1<<20)}
	label := w.chatAddressLabel(id)
	label.MaxLines = 1
	fits := func() bool {
		m := op.Record(gtx.Ops)
		width := label.Layout(measure).Size.X
		m.Stop()
		return width <= gtx.Constraints.Max.X
	}
	if fits() {
		return label
	}
	label.TextSize = 11
	if fits() || len(id) <= 2 {
		return label
	}
	// Prefer the original 8…6 fingerprint. On small screens and at large
	// font scales shorten both sides, keeping the final digits visible.
	for _, ends := range [][2]int{{8, 6}, {6, 4}, {4, 4}, {3, 3}, {2, 2}} {
		first, last := ends[0], ends[1]
		if first+last >= len(id) {
			continue
		}
		label.Text = id[:first] + "…" + id[len(id)-last:]
		if fits() {
			return label
		}
	}
	label.Text = id[:1] + "…" + id[len(id)-1:]
	return label
}

func (w *Window) layoutChatIDButton(gtx layout.Context) layout.Dimensions {
	id := w.snap.ActivePeer.String()
	// Flex has already subtracted Back, avatar, PQ and gaps.
	title := min(gtx.Sp(104), gtx.Constraints.Max.X/2)
	available := gtx.Constraints.Max.X - title
	gtx.Constraints.Max.X = max(gtx.Constraints.Min.X, available)
	dims := layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Inset{Left: 8, Right: 8}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			return w.chatHeaderIDLabel(gtx, id).Layout(gtx)
		})
	})
	semantic.LabelOp(w.t("chat.identity_label") + " " + id).Add(gtx.Ops)
	semantic.DescriptionOp(w.t("chat.show_contact")).Add(gtx.Ops)
	return dims
}

func (w *Window) chatAddressLabel(address string) material.LabelStyle {
	label := material.Label(w.theme, unit.Sp(12), address)
	label.Font.Typeface = monoTypeface
	label.Color = color.NRGBA{R: 154, G: 196, B: 235, A: 255}
	return label
}
