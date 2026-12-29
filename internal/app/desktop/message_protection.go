package desktop

import (
	"image"
	"math"
	"runtime"
	"strconv"
	"strings"

	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget/material"
	"gioui.org/x/component"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// message_protection.go is what the chat shows about the encryption a
// message was read under: the mark in the bubble's status line, the tooltip
// over it, and the first lines of the message menu. See
// docs/design/CHANGES-pq-protection-mark.md and docs/ui.md.

// markTooltipOnHover says whether this build shows the mark's tooltip on
// hover. Not on a phone: a long press on the bubble already opens the message
// menu, and a TipArea passes the press through and fires on the same
// threshold, so one press would open both, the menu over the tooltip. There
// the menu's first lines say the same thing.
const markTooltipOnHover = runtime.GOOS != "android" && runtime.GOOS != "ios"

// The algorithm of each layer, the same in every language. No-break spaces
// and word joiners hold a name on one line: the menu wraps its text, and a
// name broken at a hyphen or around its " + " reads as two names.
const (
	// classicAlgorithmName is the dm-v1 encryption of the classic layer.
	classicAlgorithmName  = "X25519\u00a0+\u00a0AES\u2060-\u2060256\u2060-\u2060GCM"
	mlKEM768AlgorithmName = "ML\u2060-\u2060KEM\u2060-\u2060768"
)

// algorithmPositionSeparator joins a layer's position to its algorithm. The
// no-break spaces keep the number on the line of the name it counts.
const algorithmPositionSeparator = "\u00a0·\u00a0"

// algorithmLine is one layer as the protection lists it under its header:
// the layer's algorithm, after its position from the innermost layer when
// there is more than one. It is a line of its own wherever it is shown.
type algorithmLine string

// protectionView is what the chat shows for one message's protection: a
// header that says what kind of protection it is, and the algorithms it
// consists of, one line per layer from the innermost out.
type protectionView struct {
	// mark is nil when the message carries none: classic, or not determined.
	// Those two differ by the header, in the message menu.
	mark *ui.ProtectionMark
	// header is in the interface language. Every state has one.
	header string
	// algorithms is empty when the protection is not determined: nothing
	// known is there to list.
	algorithms []algorithmLine
}

// text is the header over its algorithm lines, one per line: what the
// tooltip shows and the screen reader reads for the mark, so that neither
// says less than the menu.
func (v protectionView) text() string {
	lines := make([]string, 0, 1+len(v.algorithms))
	lines = append(lines, v.header)
	for _, line := range v.algorithms {
		lines = append(lines, string(line))
	}
	return strings.Join(lines, "\n")
}

// describeProtection maps a message's protection to what lang shows for it.
// The layers come from the profile registry, not from the message, so a
// profile reads the same on every message it protects.
func describeProtection(protection domain.MessageProtection, lang string) protectionView {
	undetermined := protectionView{header: translate(lang, "chat.protection.unknown")}
	switch {
	case protection.IsClassic():
		return protectionView{
			header:     translate(lang, "chat.protection.header.classic"),
			algorithms: []algorithmLine{classicAlgorithmName},
		}
	case !protection.Determined():
		return undetermined
	}
	profile, layered := protection.LayerProfile()
	if !layered {
		return undetermined
	}
	kinds, err := profile.Layers()
	if err != nil {
		return undetermined
	}
	view, ok := layeredProtectionView(translate(lang, "chat.protection.header.builtin"), ui.ProtectionBuiltin, kinds)
	if !ok {
		return undetermined
	}
	return view
}

// layeredProtectionView is a message under kinds, innermost first: header,
// a line per layer, and the mark with their count in origin's colour. ok is
// false when this build cannot name a layer — such a profile is not shown
// as anything it might not be.
func layeredProtectionView(header string, origin ui.ProtectionOrigin, kinds []domain.LayerKind) (protectionView, bool) {
	lines := make([]algorithmLine, 0, len(kinds))
	for i, kind := range kinds {
		name, ok := layerAlgorithmName(kind)
		if !ok {
			return protectionView{}, false
		}
		lines = append(lines, numberedAlgorithmLine(i+1, len(kinds), name))
	}
	view := protectionView{header: header, algorithms: lines}
	view.mark = &ui.ProtectionMark{Layers: len(kinds), Origin: origin, Description: view.text()}
	return view, true
}

// numberedAlgorithmLine numbers a layer only when there are others: the
// numbers are there to be matched against the count on the mark, and a lone
// layer has nothing to be counted against.
func numberedAlgorithmLine(position, layers int, name string) algorithmLine {
	if layers == 1 {
		return algorithmLine(name)
	}
	return algorithmLine(strconv.Itoa(position) + algorithmPositionSeparator + name)
}

// layerAlgorithmName is the algorithm a layer of kind encrypts with.
func layerAlgorithmName(kind domain.LayerKind) (string, bool) {
	switch kind {
	case domain.LayerKindClassic:
		return classicAlgorithmName, true
	case domain.LayerKindMLKEM768:
		return mlKEM768AlgorithmName, true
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
		// The status row is left to right everywhere; the tooltip is in the
		// interface language and reads in its direction.
		gtx.Locale = textLocale(w.language)
		tip := w.protectionTooltip(view)
		return w.protectionTip(ref).Layout(gtx, tip, func(gtx layout.Context) layout.Dimensions {
			return draw(leftToRight(gtx))
		})
	}
}

// protectionTooltip is the mark's tooltip: the header and the algorithm
// lines, one per line — the tooltip's label breaks at a newline as the menu
// does at a row.
func (w *Window) protectionTooltip(view protectionView) component.Tooltip {
	return component.PlatformTooltip(w.theme, view.text())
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

// msgMenuProtectionLine is the head of the message menu: the mark's icon, when the
// message has one, and the header beside it; the algorithm lines below. It
// is a header, not an item — it takes no press and no focus.
func (w *Window) msgMenuProtectionLine(gtx layout.Context, message service.DirectMessage) layout.Dimensions {
	view := describeProtection(message.Protection, w.language)
	return w.contextMenuHeaderFrame(gtx, func(gtx layout.Context) layout.Dimensions {
		rows := make([]layout.FlexChild, 0, 1+len(view.algorithms))
		rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.protectionHeaderRow(gtx, view)
		}))
		for _, line := range view.algorithms {
			rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				// An algorithm is technical text: left to right in every
				// locale, like the status row, so "1 · X25519 …" never
				// reads with its number at the far end.
				return layout.Inset{Top: unit.Dp(2)}.Layout(leftToRight(gtx), func(gtx layout.Context) layout.Dimensions {
					return inkAlignedLabel(gtx, w.protectionAlgorithmLabel(line))
				})
			}))
		}
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, rows...)
	})
}

// protectionMarkGapDp is the air between the mark and the header in the
// message menu. Named because the menu's width is worked out from it too.
const protectionMarkGapDp = 6

// protectionHeaderRow is the mark's icon, the gap, and the header in the
// header colour. The icon goes without the number the bubble shows beside it:
// the numbered algorithm lines right below count the layers, and a count in
// the header only repeated them. The row is moved back so its first ink — the mark's, or the header's when
// there is no mark — starts on the edge the algorithm lines and the items
// start their ink on.
func (w *Window) protectionHeaderRow(gtx layout.Context, view protectionView) layout.Dimensions {
	label := w.protectionHeaderLabel(view)
	if view.mark == nil {
		return inkAlignedLabel(gtx, label)
	}
	mark := *view.mark
	return inkAligned(gtx, ui.ProtectionMarkLeadingInkPx(gtx), func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
			layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return layout.Inset{Right: unit.Dp(protectionMarkGapDp)}.Layout(leftToRight(gtx), func(gtx layout.Context) layout.Dimensions {
					return w.kit().ProtectionMarkIcon(gtx, mark)
				})
			}),
			layout.Flexed(1, label.Layout),
		)
	})
}

// protectionHeaderLabel is the header line's text in the header colour.
func (w *Window) protectionHeaderLabel(view protectionView) material.LabelStyle {
	label := material.Caption(w.theme, view.header)
	label.Color = contextMenuHeaderColor()
	return label
}

// protectionAlgorithmLabel is one algorithm line of the menu. It is set in
// the fixed-width face of the chat header's address, because a name like
// "AES-256-GCM" is read character by character; and in the items' colour,
// because it is what the header is about, not a dim annotation of it.
func (w *Window) protectionAlgorithmLabel(line algorithmLine) material.LabelStyle {
	label := material.Caption(w.theme, string(line))
	label.Font.Typeface = monoTypeface
	label.Color = contextMenuItemColor()
	return label
}

// msgMenuWantWidthPx is the width the message menu asks for: msgMenuWidthDp,
// or more when the protection block needs it. An algorithm line has no break
// inside its names, so a card narrower than the line does not wrap it at a
// space — it cuts a name in two ("AES-256-GC" over "M"). The header is held
// on one line too, so "PQ" is not left alone below it. It is still a want:
// msgOverlayWidth cuts it down on a window that cannot hold it.
func (w *Window) msgMenuWantWidthPx(gtx layout.Context) int {
	want := gtx.Dp(unit.Dp(msgMenuWidthDp))
	if isMobile {
		want = gtx.Dp(284)
	}
	if w.msgContextMsg == nil {
		return want
	}
	view := describeProtection(w.msgContextMsg.Protection, w.language)
	block := w.protectionBlockNaturalWidthPx(gtx, view) + 2*gtx.Dp(unit.Dp(contextMenuHeaderSideDp))
	return max(want, block+msgMenuCardChromePx(gtx))
}

// protectionBlockNaturalWidthPx is the width of the widest row of the
// protection block laid out without a width limit: the header row (mark, gap,
// header) or one algorithm line. Each row is counted less the amount it is
// moved back to start its ink on the edge, since that is room it does not
// take on the right.
func (w *Window) protectionBlockNaturalWidthPx(gtx layout.Context, view protectionView) int {
	measure := gtx
	measure.Ops = new(op.Ops)
	measure.Constraints = layout.Constraints{Max: image.Pt(math.MaxInt32/4, gtx.Constraints.Max.Y)}

	label := w.protectionHeaderLabel(view)
	header := label.Layout(measure).Size.X - leadingInkPx(measure, label)
	if view.mark != nil {
		header = label.Layout(measure).Size.X + w.kit().ProtectionMarkIcon(measure, *view.mark).Size.X +
			gtx.Dp(unit.Dp(protectionMarkGapDp)) - ui.ProtectionMarkLeadingInkPx(measure)
	}
	widest := header
	for _, line := range view.algorithms {
		algorithm := w.protectionAlgorithmLabel(line)
		widest = max(widest, algorithm.Layout(measure).Size.X-leadingInkPx(measure, algorithm))
	}
	return widest
}
