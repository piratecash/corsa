package desktop

import (
	"runtime"
	"strings"

	"gioui.org/layout"
	"gioui.org/unit"
	"gioui.org/widget/material"
	"gioui.org/x/component"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// message_protection.go is what the chat shows about the encryption a
// message was read under: the mark in the bubble's status line, the tooltip
// over it, and the first line of the message menu. See
// docs/design/CHANGES-pq-protection-mark.md and docs/ui.md.

// markTooltipOnHover says whether this build shows the mark's tooltip on
// hover. Not on a phone: a long press on the bubble already opens the message
// menu, and a TipArea passes the press through and fires on the same
// threshold, so one press would open both, the menu over the tooltip. There
// the menu's first line says the same thing.
const markTooltipOnHover = runtime.GOOS != "android" && runtime.GOOS != "ios"

// mlKEM768Name is the outer layer's algorithm, the same in every language.
// Word joiners hold it on one line: the menu wraps its text, and the name
// broken at a hyphen reads as two names.
const mlKEM768Name = "ML\u2060-\u2060KEM\u2060-\u2060768"

// protectionView is what the chat shows for one message's protection.
type protectionView struct {
	// mark is nil when the message carries none: classic, or not determined.
	// Those two differ only by the phrase, in the message menu.
	mark *ui.ProtectionMark
	// phrase is the sentence of the tooltip, the menu line and the screen
	// reader. Every state has one.
	phrase string
}

// describeProtection maps a message's protection to what lang shows for it.
// The layer count and composition come from the profile registry, not from
// the message, so a profile reads the same on every message it protects.
func describeProtection(protection domain.MessageProtection, lang string) protectionView {
	undetermined := protectionView{phrase: translate(lang, "chat.protection.unknown")}
	switch {
	case protection.IsClassic():
		return protectionView{phrase: translate(lang, "chat.protection.classic")}
	case !protection.Determined():
		return undetermined
	}
	profile, layered := protection.LayerProfile()
	if !layered {
		return undetermined
	}
	composition, layers, ok := profileComposition(profile, lang)
	if !ok {
		// A layer this build cannot name is not shown as anything it might
		// not be.
		return undetermined
	}
	phrase := translateCount(lang, "chat.protection.builtin", layers, composition, int(profile))
	return protectionView{
		mark:   &ui.ProtectionMark{Layers: layers, Origin: ui.ProtectionBuiltin, Description: phrase},
		phrase: phrase,
	}
}

// profileComposition names the profile's layers from the innermost out,
// joined with " + ", and counts them.
func profileComposition(profile domain.LayerProfileID, lang string) (string, int, bool) {
	kinds, err := profile.Layers()
	if err != nil {
		return "", 0, false
	}
	names := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		name, ok := protectionLayerName(kind, lang)
		if !ok {
			return "", 0, false
		}
		names = append(names, name)
	}
	return strings.Join(names, " + "), len(kinds), true
}

// protectionLayerName is how one layer is named in a phrase. Only "classic"
// is a word; an algorithm keeps its own name in every language.
func protectionLayerName(kind domain.LayerKind, lang string) (string, bool) {
	switch kind {
	case domain.LayerKindClassic:
		return translate(lang, "chat.protection.layer.classic"), true
	case domain.LayerKindMLKEM768:
		return mlKEM768Name, true
	default:
		return "", false
	}
}

// bubbleProtectionMark is the mark at the left of the status line, and nil
// when the message carries none. On a desktop build it wears the tooltip.
func (w *Window) bubbleProtectionMark(message service.DirectMessage) layout.Widget {
	view := describeProtection(message.Protection, w.language)
	if view.mark == nil {
		return nil
	}
	mark := *view.mark
	draw := func(gtx layout.Context) layout.Dimensions {
		return w.kit().ProtectionMark(gtx, mark)
	}
	if !markTooltipOnHover {
		return draw
	}
	ref := messageRef(message)
	return func(gtx layout.Context) layout.Dimensions {
		// The status row is left to right everywhere; the tooltip is a
		// sentence in the interface language and reads in its direction.
		gtx.Locale = textLocale(w.language)
		tip := component.PlatformTooltip(w.theme, view.phrase)
		return w.protectionTip(ref).Layout(gtx, tip, func(gtx layout.Context) layout.Dimensions {
			return draw(leftToRight(gtx))
		})
	}
}

// protectionTip returns the mark's tooltip state for one message, creating
// it on first use. The map is per-message state like messageSelectables and
// is emptied with it (resetConversationStateOnPeerChange,
// dropStateOfRemovedMessages).
func (w *Window) protectionTip(ref domain.MessageRef) *component.TipArea {
	tip := w.msgProtectionTips[ref]
	if tip == nil {
		tip = new(component.TipArea)
		w.msgProtectionTips[ref] = tip
	}
	return tip
}

// msgMenuProtectionLine is the first line of the message menu: the mark, when
// the message has one, and the protection sentence. It is a header, not an
// item — it takes no press and no focus.
func (w *Window) msgMenuProtectionLine(gtx layout.Context, message service.DirectMessage) layout.Dimensions {
	view := describeProtection(message.Protection, w.language)
	return w.contextMenuHeaderFrame(gtx, func(gtx layout.Context) layout.Dimensions {
		children := make([]layout.FlexChild, 0, 2)
		if view.mark != nil {
			mark := *view.mark
			children = append(children, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Right: unit.Dp(6)}.Layout(leftToRight(gtx), func(gtx layout.Context) layout.Dimensions {
					return w.kit().ProtectionMark(gtx, mark)
				})
			}))
		}
		children = append(children, layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(w.theme, view.phrase)
			label.Color = contextMenuHeaderColor()
			return label.Layout(gtx)
		}))
		return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx, children...)
	})
}
