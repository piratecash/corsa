package ui

import (
	"image"
	"image/color"

	"gioui.org/io/system"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/unit"
)

// message_bubble.go is the frame around one chat message: its border, its
// width, and the ORDER of the five things it can hold. See screen `7g` of
// docs/design/CHANGES-reactions.md.
//
// The order is the reason this is a component. It used to be a sequence of
// appends inside one 180-line function, where a fifth part — the reaction row —
// could be added in four different places and three of them would have looked
// almost right. Here the five slots are fields, the spacing between them is
// fixed, and a caller that has nothing for a slot passes nil.
//
// What goes IN the slots is not this package's business. The quote resolves a
// message by ID, the body may be a file card, the status line reads delivery
// receipts — all of them reach into application state, and a component that
// reached with them would be a screen.

const (
	// MessageBubbleMaxWidthDp caps how wide a bubble grows on a desktop window.
	// A message line longer than this is harder to read, not easier.
	MessageBubbleMaxWidthDp = unit.Dp(520)
	// messageBubbleRadiusDp rounds the border.
	messageBubbleRadiusDp = unit.Dp(16)
	// messageBubbleInsetDp is the air between the border and the content.
	messageBubbleInsetDp = unit.Dp(10)

	// The gaps between the five slots. Each is named for the slot it precedes,
	// so a slot added later cannot borrow a neighbour's spacing by accident.
	messageBubbleHeaderGapDp    = unit.Dp(4)
	messageBubbleBodyGapDp      = unit.Dp(4)
	messageBubbleReactionsGapDp = unit.Dp(8)
	messageBubbleStatusGapDp    = unit.Dp(6)
)

// MessageBubbleFill and the small corner both identify the author.
func MessageBubbleFill(mine bool) color.NRGBA {
	if mine {
		return color.NRGBA{R: 0x25, G: 0x4d, B: 0x88, A: 255}
	}
	return color.NRGBA{R: 0x1d, G: 0x29, B: 0x39, A: 255}
}

func MessageBubbleBorder(mine bool) color.NRGBA {
	if mine {
		return color.NRGBA{R: 0x4a, G: 0x6d, B: 0xb0, A: 255}
	}
	return color.NRGBA{R: 0x37, G: 0x44, B: 0x56, A: 255}
}

// MessageBubbleHighlight is the fill behind a bubble the reader was SENT to —
// the message a reply quote points at — and the second return says whether
// there is anything to paint at all.
func MessageBubbleHighlight(mine bool, strength float32) (color.NRGBA, bool) {
	if strength <= 0 {
		return color.NRGBA{}, false
	}
	if strength > 1 {
		strength = 1
	}
	peak := float32(0x62)
	if mine {
		peak = float32(0x4e)
	}
	fill := MessageBubbleBorder(mine)
	fill.A = uint8(peak*strength + 0.5)
	if fill.A == 0 {
		return color.NRGBA{}, false
	}
	return fill, true
}

// MessageAuthorColor identifies the author in the message menu.
func MessageAuthorColor(mine bool) color.NRGBA {
	if mine {
		return color.NRGBA{R: 0xad, G: 0xcd, B: 0xff, A: 255}
	}
	return color.NRGBA{R: 0xa2, G: 0xb0, B: 0xc4, A: 255}
}

// MessageStatusColor is shared by the time, receipt, protection mark and menu.
func MessageStatusColor() color.NRGBA {
	return color.NRGBA{R: 0xbd, G: 0xd2, B: 0xee, A: 255}
}

// MessageBubble holds the ordered content and the trailing controls.
type MessageBubble struct {
	// Mine picks the border and the author colour. Which SIDE of the chat the
	// bubble sits on is the caller's — it is a property of the list, not of the
	// bubble.
	Mine bool
	// Quote is the reply block, drawn above the header. nil when the message
	// answers nothing.
	Quote layout.Widget
	// Header is optional in a one-to-one conversation.
	Header layout.Widget
	// Body is the message text or the file card. Always present.
	Body layout.Widget
	// Reactions is the chip row. nil when the message has none — which is not
	// the same as a widget that draws nothing, because a nil slot also drops
	// the spacer above it.
	Reactions layout.Widget
	// Status is the line under the body — normally a MessageStatusRow: the
	// protection mark and the delivery status. nil when the message has
	// neither, which drops the gap above it.
	Status layout.Widget
	// Menu stays reachable on touch even for a short one-line text.
	Menu         layout.Widget
	InlineStatus bool
	// Highlight fills the bubble, 0 for none and 1 for the full strength of
	// MessageBubbleHighlight. It is a level rather than a flag because the
	// only thing that sets it is a fade, and a caller holding a flag would
	// have to own the fade's colours to animate it.
	Highlight float32
}

// MessageBubble draws one, no wider than MessageBubbleMaxWidthDp.
func (k Kit) MessageBubble(gtx layout.Context, bubble MessageBubble) layout.Dimensions {
	gtx.Constraints.Max.X = min(gtx.Constraints.Max.X, gtx.Dp(MessageBubbleMaxWidthDp))

	gtx.Constraints.Min.X = 0
	content := op.Record(gtx.Ops)
	pad := layout.Inset{Top: 6, Bottom: 6, Left: messageBubbleInsetDp, Right: messageBubbleInsetDp}
	dims := pad.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		return bubbleContent(gtx, bubble)
	})
	call := content.Stop()
	radius := min(gtx.Dp(messageBubbleRadiusDp), dims.Size.X/2, dims.Size.Y/2)
	frame := clip.UniformRRect(image.Rectangle{Max: dims.Size}, radius)
	if bubble.Mine {
		frame.SE = min(radius, gtx.Dp(4))
	} else {
		frame.SW = min(radius, gtx.Dp(4))
	}
	area := frame.Push(gtx.Ops)
	paint.Fill(gtx.Ops, MessageBubbleFill(bubble.Mine))
	if fill, ok := MessageBubbleHighlight(bubble.Mine, bubble.Highlight); ok {
		paint.Fill(gtx.Ops, fill)
	}
	area.Pop()
	paint.FillShape(gtx.Ops, MessageBubbleBorder(bubble.Mine), clip.Stroke{Path: frame.Path(gtx.Ops), Width: float32(gtx.Dp(1))}.Op())
	call.Add(gtx.Ops)
	return dims
}

// Record each interactive widget just once. Re-measuring a selectable, menu
// button or file card would also drain its events a second time.
func bubbleContent(gtx layout.Context, bubble MessageBubble) layout.Dimensions {
	record := func(gtx layout.Context, widget layout.Widget) (image.Point, op.CallOp) {
		m := op.Record(gtx.Ops)
		dims := widget(gtx)
		return dims.Size, m.Stop()
	}
	place := func(x, y int, call op.CallOp) {
		defer op.Offset(image.Pt(x, y)).Push(gtx.Ops).Pop()
		call.Add(gtx.Ops)
	}

	body, drawBody := record(gtx, func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx, messageBubbleSlots(bubble)...)
	})
	// A reaction replaces the text as the left side of the final line.
	// Keep the card above it at its original width.
	left, drawLeft := body, drawBody
	top := 0
	inline := bubble.InlineStatus && bubble.Quote == nil && bubble.Header == nil
	lineLimit := gtx.Constraints.Max.X
	if bubble.Reactions != nil {
		drawBody.Add(gtx.Ops)
		top = body.Y + gtx.Dp(messageBubbleReactionsGapDp)
		chips := gtx
		if !inline {
			// A file or quote should not get wider when someone reacts.
			lineLimit = min(lineLimit, body.X)
			chips.Constraints.Max.X = lineLimit
		}
		left, drawLeft = record(chips, bubble.Reactions)
		inline = true
	}

	size := image.Pt(max(body.X, left.X), top+left.Y)
	if bubble.Status == nil && bubble.Menu == nil {
		place(0, top, drawLeft)
		return layout.Dimensions{Size: size}
	}
	menu, drawMenu := record(gtx, optionalWidget(bubble.Menu))
	gtx.Constraints.Max.X = max(0, gtx.Constraints.Max.X-menu.X)
	if !inline {
		gtx.Constraints.Min.X = max(0, body.X-menu.X)
	}
	status, drawStatus := record(gtx, optionalWidget(bubble.Status))
	width, height := status.X+menu.X, max(status.Y, menu.Y)
	combined := left.X + gtx.Dp(10) + width
	if inline && combined <= lineLimit {
		if bubble.Reactions != nil {
			top = body.Y + gtx.Dp(messageBubbleStatusGapDp)
		}
		size.X = max(size.X, combined)
		rowHeight := max(left.Y, height)
		size.Y = top + rowHeight
		top += (rowHeight - left.Y) / 2
		height = rowHeight
	} else {
		size.X = max(size.X, width)
		size.Y += gtx.Dp(messageBubbleStatusGapDp) + height
	}
	place(0, top, drawLeft)
	place(size.X-width, size.Y-height+(height-status.Y)/2, drawStatus)
	place(size.X-menu.X, size.Y-height+(height-menu.Y)/2, drawMenu)
	return layout.Dimensions{Size: size}
}

// The content slots precede the status and menu. Omit gaps for missing slots.
func messageBubbleSlots(bubble MessageBubble) []layout.FlexChild {
	children := make([]layout.FlexChild, 0, 5)
	if bubble.Quote != nil {
		children = append(children,
			layout.Rigid(bubble.Quote),
			layout.Rigid(layout.Spacer{Height: messageBubbleHeaderGapDp}.Layout),
		)
	}
	if bubble.Header != nil {
		children = append(children, layout.Rigid(bubble.Header), layout.Rigid(layout.Spacer{Height: messageBubbleBodyGapDp}.Layout))
	}
	children = append(children, layout.Rigid(bubble.Body))
	return children
}

// MessageStatusRow is the line under a message: the protection mark at the
// left edge and the delivery status at the right, either one optional. It
// is nil when both are, so the bubble drops the gap above it too — an empty
// row would leave 6dp of air under every classic incoming message.
//
// The row uses its intrinsic width unless the body sets a minimum, pushing the
// status to the right. It is laid out left to right in every locale: it is
// technical, like the ticks and the time it carries, and the mark stays on
// the left in an Arabic window too.
func MessageStatusRow(mark, status layout.Widget) layout.Widget {
	if mark == nil && status == nil {
		return nil
	}
	return func(gtx layout.Context) layout.Dimensions {
		gtx.Locale.Direction = system.LTR
		gap := 0
		if mark != nil && status != nil {
			gap = gtx.Dp(7)
		}
		return layout.Flex{Alignment: layout.Middle, Spacing: layout.SpaceBetween, Gap: gap}.Layout(gtx,
			layout.Rigid(optionalWidget(mark)), layout.Rigid(optionalWidget(status)),
		)
	}
}

// optionalWidget draws nothing, at no size, for an absent part.
func optionalWidget(w layout.Widget) layout.Widget {
	if w == nil {
		return func(layout.Context) layout.Dimensions { return layout.Dimensions{} }
	}
	return w
}
