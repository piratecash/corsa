package desktop

import (
	"image"
	"image/color"

	"gioui.org/io/event"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/unit"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
)

var blockedTint = color.NRGBA{R: 255, G: 107, B: 112, A: 255}

func (w *Window) drawBlockedBadge(gtx layout.Context, avatarSize unit.Dp) {
	size := avatarSize * 0.48
	side := gtx.Dp(size)
	offset := gtx.Dp(avatarSize) - side
	defer op.Offset(image.Pt(offset, offset)).Push(gtx.Ops).Pop()
	paint.FillShape(gtx.Ops, ui.PanelFill(), clip.Ellipse{Max: image.Pt(side, side)}.Op(gtx.Ops))
	ui.Icon(gtx, w.blockIcon, size, blockedTint)
}

func (w *Window) composerFocusTarget() event.Tag {
	if w.client.UserBlocks().Contains(w.snap.ActivePeer) {
		return &w.chatUnblock
	}
	return &w.messageEditor
}

func (w *Window) layoutBlockedComposer(gtx layout.Context) layout.Dimensions {
	w.chatUnblockPeer = w.snap.ActivePeer
	return layout.UniformInset(8).Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(w.blockErrorNotice),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				gtx.Constraints.Min.Y = min(gtx.Dp(44), gtx.Constraints.Max.Y)
				return w.kit().ModalActionButton(gtx, &w.chatUnblock, w.unlockIcon, w.t("block.undo"), false)
			}),
		)
	})
}

func (w *Window) handleChatUnblock(gtx layout.Context) {
	// A click belongs to the peer displayed when the button was drawn.
	peer := w.chatUnblockPeer
	if peer.IsZero() || !w.chatUnblock.Clicked(gtx) || peer != w.snap.ActivePeer || w.contextMenuOpen() {
		return
	}
	if w.client.UserBlocks().Contains(peer) && w.setUserBlocked(peer, false) {
		w.chatUnblockPeer = domain.PeerIdentity{}
	}
}

func (w *Window) peerMenuBlockTag() event.Tag {
	if w.contextMenuPeer.IsZero() || w.client.UserBlocks() == nil || w.contextMenuPeer == w.client.Address() {
		return nil
	}
	return &w.ctxMenuBlock
}

func (w *Window) peerMenuBlockItem(gtx layout.Context) layout.Dimensions {
	if w.peerMenuBlockTag() == nil {
		return layout.Dimensions{}
	}
	blocked := w.client.UserBlocks().Contains(w.contextMenuPeer)
	label, fg, icon := w.t("block.action"), blockedTint, w.blockIcon
	if blocked {
		label, fg, icon = w.t("block.undo"), contextMenuItemColor(), w.unlockIcon
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			if isMobile {
				if blocked {
					return w.peerAction(gtx, &w.ctxMenuBlock, label, menuGreen, menuUnlock)
				}
				return w.peerAction(gtx, &w.ctxMenuBlock, label, color.NRGBA{255, 181, 100, 255}, menuHand)
			}
			return w.contextMenuItemWithIcon(gtx, &w.ctxMenuBlock, label, fg, func(gtx layout.Context) layout.Dimensions {
				return ui.Icon(gtx, icon, 18, fg)
			})
		}),
		layout.Rigid(w.blockErrorNotice))
}

func (w *Window) setUserBlocked(peer domain.PeerIdentity, blocked bool) bool {
	err := w.client.SetUserBlocked(peer, blocked)
	w.blockSaveFailed = err != nil
	w.invalidate()
	return err == nil
}

func (w *Window) blockErrorNotice(gtx layout.Context) layout.Dimensions {
	if !w.blockSaveFailed {
		return layout.Dimensions{}
	}
	label := material.Caption(w.theme, w.t("block.error"))
	label.Color = color.NRGBA{R: 255, G: 155, B: 132, A: 255}
	return label.Layout(gtx)
}

// Use the full address even when an alias is available. The list survives
// contact removal and two contacts may have the same display name.
func (c *consoleModal) layoutBlockedUsers(gtx layout.Context) layout.Dimensions {
	w := c.parent
	list := w.client.UserBlocks()
	if list == nil {
		return layout.Dimensions{}
	}
	peers := list.Users()
	if c.unblockButtons == nil {
		c.unblockButtons = make(map[domain.PeerIdentity]*widget.Clickable)
	}
	for peer := range c.unblockButtons {
		if !list.Contains(peer) {
			delete(c.unblockButtons, peer)
		}
	}
	rows := []layout.FlexChild{
		layout.Rigid(func(gtx layout.Context) layout.Dimensions { return c.settingsHeading(gtx, w.t("block.title")) }),
		layout.Rigid(w.blockErrorNotice),
	}
	if len(peers) == 0 {
		rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, w.t("block.empty"))
			label.Color = settingsStatusColor()
			return label.Layout(gtx)
		}))
	}
	for _, peer := range peers {
		if c.unblockButtons[peer] == nil {
			c.unblockButtons[peer] = new(widget.Clickable)
		}
		rows = append(rows, layout.Rigid(layout.Spacer{Height: settingsBlockGapDp}.Layout),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				text := peer.String()
				if alias := w.prefs.Alias(peer); alias != "" {
					text = alias + "\n" + text
				}
				label := material.Caption(w.theme, text)
				label.Color = settingsHeadingColor()
				return label.Layout(leftToRight(gtx))
			}),
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return c.layoutSettingsAction(gtx, c.unblockButtons[peer], w.t("block.undo"))
			}))
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx, rows...)
}
