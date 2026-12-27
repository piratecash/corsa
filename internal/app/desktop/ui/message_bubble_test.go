package ui

import (
	"image"
	"testing"

	"gioui.org/layout"
	"gioui.org/unit"
)

// slotRecorder reports the order the bubble laid its slots out in, and where
// each one started. The gaps between them are the design's, and a slot inserted
// in the wrong place is exactly the mistake this component exists to prevent.
type slotRecorder struct {
	order []string
	top   map[string]int
}

func newSlotRecorder() *slotRecorder {
	return &slotRecorder{top: make(map[string]int)}
}

func (r *slotRecorder) slot(name string, height int) layout.Widget {
	return func(gtx layout.Context) layout.Dimensions {
		r.order = append(r.order, name)
		return layout.Dimensions{Size: image.Pt(gtx.Constraints.Max.X, height)}
	}
}

func TestMessageBubbleDrawsItsSlotsInDesignOrder(t *testing.T) {
	recorder := newSlotRecorder()
	gtx := testGtx(600, 400, 1)

	testKit(t).MessageBubble(gtx, MessageBubble{
		Mine:      true,
		Quote:     recorder.slot("quote", 20),
		Header:    recorder.slot("header", 16),
		Body:      recorder.slot("body", 30),
		Reactions: recorder.slot("reactions", 22),
		Status:    recorder.slot("status", 12),
	})

	want := []string{"quote", "header", "body", "reactions", "status"}
	if len(recorder.order) != len(want) {
		t.Fatalf("bubble drew %v, want %v", recorder.order, want)
	}
	for index, name := range want {
		if recorder.order[index] != name {
			t.Fatalf("bubble drew %v, want %v", recorder.order, want)
		}
	}
}

// A nil slot takes its spacer with it. A reaction row that drew nothing but
// still reported a size would leave 8dp of air under every message that has no
// reactions — which today is every message.
func TestMessageBubbleDropsTheSpacerOfAnAbsentSlot(t *testing.T) {
	kit := testKit(t)
	gtx := testGtx(600, 400, 1)

	bare := newSlotRecorder()
	without := kit.MessageBubble(gtx, MessageBubble{
		Header: bare.slot("header", 16),
		Body:   bare.slot("body", 30),
	})

	empty := newSlotRecorder()
	with := kit.MessageBubble(gtx, MessageBubble{
		Header:    empty.slot("header", 16),
		Body:      empty.slot("body", 30),
		Reactions: empty.slot("reactions", 0),
	})

	if with.Size.Y <= without.Size.Y {
		t.Fatalf("a zero-height reactions slot cost %d extra pixels, want the gap to be present when the slot is",
			with.Size.Y-without.Size.Y)
	}
	if got, want := with.Size.Y-without.Size.Y, gtx.Dp(messageBubbleReactionsGapDp); got != want {
		t.Fatalf("a present but empty reactions slot added %dpx, want exactly the %dpx gap", got, want)
	}
}

// The bubble caps its own width. Handed a desktop-wide chat area it must not
// stretch a two-word message across 1200px.
func TestMessageBubbleCapsItsWidth(t *testing.T) {
	gtx := testGtx(1200, 400, 1)
	recorder := newSlotRecorder()

	dims := testKit(t).MessageBubble(gtx, MessageBubble{
		Header: recorder.slot("header", 16),
		Body:   recorder.slot("body", 30),
	})

	if want := gtx.Dp(MessageBubbleMaxWidthDp); dims.Size.X > want {
		t.Fatalf("bubble width = %d, want at most %d", dims.Size.X, want)
	}
}

func TestMessageBubbleColoursDifferBySender(t *testing.T) {
	if MessageBubbleFill(true) == MessageBubbleFill(false) {
		t.Error("incoming and outgoing fills must differ")
	}
	if MessageBubbleBorder(true) == MessageBubbleBorder(false) {
		t.Fatal("both senders draw the same border, so nothing tells them apart")
	}
	if MessageAuthorColor(true) == MessageAuthorColor(false) {
		t.Fatal("both senders draw the same author colour")
	}
}

func TestMessageBubbleGapsFollowTheDesign(t *testing.T) {
	for _, tt := range []struct {
		name string
		got  unit.Dp
		want unit.Dp
	}{
		{name: "after the quote", got: messageBubbleHeaderGapDp, want: 4},
		{name: "after the header", got: messageBubbleBodyGapDp, want: 4},
		{name: "before the reactions", got: messageBubbleReactionsGapDp, want: 8},
		{name: "before the status", got: messageBubbleStatusGapDp, want: 6},
	} {
		if tt.got != tt.want {
			t.Errorf("gap %s = %v, want %v", tt.name, tt.got, tt.want)
		}
	}
}

// A highlight is a light, not a layout: it says which message the reader was
// sent to, and a bubble that changed size to say it would move every message
// under it on the frame the fade began and again on the frame it ended.
func TestAHighlightDoesNotResizeTheBubble(t *testing.T) {
	kit := testKit(t)
	recorder := newSlotRecorder()
	plain := kit.MessageBubble(testGtx(600, 400, 1), MessageBubble{
		Mine:   true,
		Header: recorder.slot("header", 16),
		Body:   recorder.slot("body", 30),
	})
	lit := kit.MessageBubble(testGtx(600, 400, 1), MessageBubble{
		Mine:      true,
		Header:    recorder.slot("header", 16),
		Body:      recorder.slot("body", 30),
		Highlight: 1,
	})
	if plain.Size != lit.Size {
		t.Fatalf("lit bubble is %v, unlit is %v", lit.Size, plain.Size)
	}
}

func TestAHighlightIsTheBubblesOwnColourAtPartialOpacity(t *testing.T) {
	for _, mine := range []bool{true, false} {
		if _, ok := MessageBubbleHighlight(mine, 0); ok {
			t.Fatalf("mine=%v: an unlit bubble still has something to paint", mine)
		}
		full, ok := MessageBubbleHighlight(mine, 1)
		if !ok {
			t.Fatalf("mine=%v: a fully lit bubble has nothing to paint", mine)
		}
		border := MessageBubbleBorder(mine)
		if full.R != border.R || full.G != border.G || full.B != border.B {
			t.Fatalf("mine=%v: highlight %v is not the border's colour %v — the palette "+
				"is closed, and a light is the message's own hue", mine, full, border)
		}
		if full.A >= border.A {
			t.Fatalf("mine=%v: highlight alpha %d is not below the border's %d, so the "+
				"fill would swallow the text it sits behind", mine, full.A, border.A)
		}
		half, ok := MessageBubbleHighlight(mine, 0.5)
		if !ok || half.A == 0 || half.A >= full.A {
			t.Fatalf("mine=%v: half strength gives alpha %d against a peak of %d",
				mine, half.A, full.A)
		}
		// A level arriving above 1 is a clock that jumped, not a brighter
		// light: it must not wrap the alpha byte round to nothing.
		if over, ok := MessageBubbleHighlight(mine, 4); !ok || over != full {
			t.Fatalf("mine=%v: strength 4 gives %v, want the peak %v", mine, over, full)
		}
	}
}

func TestBubbleFitsInlineOrWrapsWithoutReplayingWidgets(t *testing.T) {
	for _, width := range []int{180, 400} {
		calls := 0
		slot := func(w int) layout.Widget {
			return func(gtx layout.Context) layout.Dimensions {
				calls++
				return layout.Dimensions{Size: image.Pt(w, 20)}
			}
		}
		size := testKit(t).MessageBubble(testGtx(width, 400, 1), MessageBubble{
			Body: slot(90), Status: MessageStatusRow(slot(20), slot(52)), Menu: slot(24), InlineStatus: true,
		}).Size
		if size.X > width || calls != 4 || (size.Y > 40) != (width == 180) {
			t.Errorf("available %d: size %v, widget layouts %d", width, size, calls)
		}
	}
}

func TestFileActionsWrapBeforeClipping(t *testing.T) {
	for _, tc := range []struct{ width, height int }{{360, 24}, {210, 54}, {128, 84}} {
		slot := func(w int) layout.Widget {
			return func(gtx layout.Context) layout.Dimensions {
				if gtx.Constraints.Max.X < w {
					t.Error("button width lost to a preceding button")
				}
				return layout.Dimensions{Size: image.Pt(w, 24)}
			}
		}
		size := WrapActions(testGtx(tc.width, 200, 1), 6, slot(114), slot(60), slot(90)).Size
		if size.X > tc.width || size.Y != tc.height {
			t.Errorf("available %d: size %v", tc.width, size)
		}
	}
}

func TestReactionsShareFileFooterWithStatusAndMenu(t *testing.T) {
	kit := testKit(t)
	slot := func(size image.Point) layout.Widget {
		return func(gtx layout.Context) layout.Dimensions {
			return layout.Dimensions{Size: gtx.Constraints.Constrain(size)}
		}
	}
	for _, width := range []int{310, 520} {
		file := MessageBubble{
			Body:   slot(image.Pt(290, 76)),
			Status: MessageStatusRow(nil, slot(image.Pt(36, 16))),
			Menu:   slot(image.Pt(24, 28)),
		}
		bare := kit.MessageBubble(testGtx(width, 400, 1), file).Size
		file.Reactions = slot(image.Pt(48, 22))
		reacted := kit.MessageBubble(testGtx(width, 400, 1), file).Size
		if reacted != bare {
			t.Errorf("one reaction added a row or widened the file: %v → %v", bare, reacted)
		}
		file.Reactions = slot(image.Pt(270, 22))
		dense := kit.MessageBubble(testGtx(width, 400, 1), file).Size
		if dense.X > bare.X || dense.Y <= reacted.Y {
			t.Errorf("crowded reactions should wrap within the file width: %v", dense)
		}
	}
}
