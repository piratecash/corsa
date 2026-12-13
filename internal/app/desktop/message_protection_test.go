package desktop

import (
	"image"
	"slices"
	"strings"
	"testing"
	"time"

	"gioui.org/gpu/headless"
	"gioui.org/io/event"
	"gioui.org/io/input"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget/material"
	"gioui.org/x/component"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

func layeredProtectionForTest(t *testing.T) domain.MessageProtection {
	t.Helper()
	protection, err := domain.LayeredMessageProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	return protection
}

// readable drops the word joiners that keep an algorithm name on one line
// and turns no-break spaces back into spaces, so an expected text can be
// written the way a person reads it.
func readable(text string) string {
	return strings.NewReplacer("\u2060", "", "\u00a0", " ").Replace(text)
}

func readableLines(lines []algorithmLine) []string {
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		out = append(out, readable(string(line)))
	}
	return out
}

// TestProtectionViewPerState: what the chat shows for each protection — a
// header for every state, because the message menu is where classic and
// "not determined" are told apart; one line per layer under it, numbered
// from the innermost only when there is more than one, since a single line
// has nothing to be counted against; and a mark only for a layered message.
func TestProtectionViewPerState(t *testing.T) {
	layered := layeredProtectionForTest(t)
	for _, tc := range []struct {
		name       string
		lang       string
		protection domain.MessageProtection
		wantMark   bool
		wantHeader string
		wantLines  []string
	}{
		{"classic", "en", domain.ClassicMessageProtection(), false,
			"Encryption: P2P, no PQ", []string{"X25519 + AES-256-GCM"}},
		{"undetermined", "en", domain.MessageProtection{}, false,
			"Encryption: unknown", []string{}},
		{"profile 1", "en", layered, true,
			"Encryption: P2P, post-quantum", []string{"1 · X25519 + AES-256-GCM", "2 · ML-KEM-768"}},
		{"classic ru", "ru", domain.ClassicMessageProtection(), false,
			"Шифрование: P2P, без PQ", []string{"X25519 + AES-256-GCM"}},
		{"undetermined ru", "ru", domain.MessageProtection{}, false,
			"Шифрование: не определено", []string{}},
		{"profile 1 ru", "ru", layered, true,
			"Шифрование: P2P, постквантовое", []string{"1 · X25519 + AES-256-GCM", "2 · ML-KEM-768"}},
		{"profile 1 fr", "fr", layered, true,
			"Chiffrement : P2P, post-quantique", []string{"1 · X25519 + AES-256-GCM", "2 · ML-KEM-768"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := describeProtection(tc.protection, tc.lang)
			if got := readable(view.header); got != tc.wantHeader {
				t.Fatalf("header = %q, want %q", got, tc.wantHeader)
			}
			if got := readableLines(view.algorithms); !slices.Equal(got, tc.wantLines) {
				t.Fatalf("algorithm lines = %q, want %q", got, tc.wantLines)
			}
			if (view.mark != nil) != tc.wantMark {
				t.Fatalf("mark = %+v, want present=%v", view.mark, tc.wantMark)
			}
			if view.mark == nil {
				return
			}
			want := ui.ProtectionMark{Layers: len(tc.wantLines), Origin: ui.ProtectionBuiltin, Description: view.text()}
			if *view.mark != want {
				t.Fatalf("mark = %+v, want %+v", *view.mark, want)
			}
		})
	}
}

// TestProtectionTextIsTheHeaderOverItsLines: the tooltip and the screen
// reader get the menu's content as one text — the header, then each
// algorithm on its own line, so nothing the menu shows is missing from them.
func TestProtectionTextIsTheHeaderOverItsLines(t *testing.T) {
	for _, tc := range []struct {
		protection domain.MessageProtection
		want       string
	}{
		{layeredProtectionForTest(t), "Encryption: P2P, post-quantum\n1 · X25519 + AES-256-GCM\n2 · ML-KEM-768"},
		{domain.ClassicMessageProtection(), "Encryption: P2P, no PQ\nX25519 + AES-256-GCM"},
		{domain.MessageProtection{}, "Encryption: unknown"},
	} {
		if got := readable(describeProtection(tc.protection, "en").text()); got != tc.want {
			t.Errorf("%v: text = %q, want %q", tc.protection, got, tc.want)
		}
	}
}

// TestAlgorithmLinesHaveNoBreakInside: the menu is narrow and wraps, and an
// algorithm name broken at a hyphen or around its " + " reads as two names;
// a position number left at the end of a line reads as a stray digit. Every
// break opportunity inside a line is closed, in every language and state.
// The lines are not translated, so every language shows the same ones.
func TestAlgorithmLinesHaveNoBreakInside(t *testing.T) {
	layered := layeredProtectionForTest(t)
	custom, ok := layeredProtectionView("custom", ui.ProtectionCustom,
		[]domain.LayerKind{domain.LayerKindClassic, domain.LayerKindMLKEM768, domain.LayerKindMLKEM768})
	if !ok {
		t.Fatal("a custom profile of named layers has no view")
	}
	viewsIn := func(lang string) map[string]protectionView {
		return map[string]protectionView{
			"classic":      describeProtection(domain.ClassicMessageProtection(), lang),
			"undetermined": describeProtection(domain.MessageProtection{}, lang),
			"profile 1":    describeProtection(layered, lang),
			"custom":       custom,
		}
	}
	english := viewsIn("en")
	for _, language := range supportedLanguages {
		lang := language.Code
		for state, view := range viewsIn(lang) {
			for _, line := range view.algorithms {
				if at, broken := breakOpportunity(string(line)); broken {
					t.Errorf("%s/%s: %q leaves a line break at rune %d", lang, state, line, at)
				}
			}
			if want := english[state].algorithms; !slices.Equal(view.algorithms, want) {
				t.Errorf("%s/%s: lines %q differ from English %q", lang, state, view.algorithms, want)
			}
		}
	}
}

// breakOpportunity reports where text could be wrapped: a plain space, or a
// hyphen without a word joiner on both sides.
func breakOpportunity(text string) (int, bool) {
	runes := []rune(text)
	for i, r := range runes {
		switch r {
		case ' ':
			return i, true
		case '-':
			if i == 0 || i == len(runes)-1 || runes[i-1] != '\u2060' || runes[i+1] != '\u2060' {
				return i, true
			}
		}
	}
	return 0, false
}

// TestCustomProfileView: no data produces a custom profile yet, but its
// header is in every catalogue and takes the name, and its layers are listed
// and counted the way a built-in profile's are — in the custom colour.
func TestCustomProfileView(t *testing.T) {
	kinds := []domain.LayerKind{domain.LayerKindClassic, domain.LayerKindMLKEM768}
	for _, tc := range []struct {
		lang string
		want string
	}{
		{"en", "Encryption: P2P, custom profile “Paranoid”"},
		{"ru", "Шифрование: P2P, свой профиль «Paranoid»"},
		{"fr", "Chiffrement : P2P, profil personnalisé « Paranoid »"},
	} {
		header := translate(tc.lang, "chat.protection.header.custom", "Paranoid")
		if got := readable(header); got != tc.want {
			t.Errorf("%s: header %q, want %q", tc.lang, got, tc.want)
		}
		view, ok := layeredProtectionView(header, ui.ProtectionCustom, kinds)
		if !ok {
			t.Fatalf("%s: no view for a custom profile of named layers", tc.lang)
		}
		if got, want := readableLines(view.algorithms), []string{"1 · X25519 + AES-256-GCM", "2 · ML-KEM-768"}; !slices.Equal(got, want) {
			t.Errorf("%s: lines %q, want %q", tc.lang, got, want)
		}
		if view.mark == nil || view.mark.Origin != ui.ProtectionCustom || view.mark.Layers != 2 {
			t.Errorf("%s: mark %+v, want two layers in the custom colour", tc.lang, view.mark)
		}
	}
}

// TestUnnamedLayerIsNotShownAsAnything: a layer this build cannot name
// gives no view, and the message reads as undetermined.
func TestUnnamedLayerIsNotShownAsAnything(t *testing.T) {
	if _, ok := layeredProtectionView("x", ui.ProtectionBuiltin, []domain.LayerKind{domain.LayerKindClassic, domain.LayerKind(200)}); ok {
		t.Fatal("a layer of an unknown kind produced a view")
	}
}

// TestAlgorithmLineIsSetLikeAnAddress: an algorithm is read character by
// character, so it is set in the fixed-width face the chat header's address
// uses, at Caption size, in the menu items' colour — it is content, not the
// header's dim annotation.
func TestAlgorithmLineIsSetLikeAnAddress(t *testing.T) {
	w := newProtectionTestWindow()
	label := w.protectionAlgorithmLabel("2 · ML-KEM-768")
	if label.Font.Typeface != monoTypeface || w.chatAddressLabel("x").Font.Typeface != monoTypeface {
		t.Fatalf("typeface %q, want the address face %q", label.Font.Typeface, monoTypeface)
	}
	if label.TextSize != material.Caption(w.theme, "").TextSize {
		t.Fatalf("size %v, want Caption", label.TextSize)
	}
	if label.Color != contextMenuItemColor() {
		t.Fatalf("colour %v, want the menu items' %v", label.Color, contextMenuItemColor())
	}
}

// TestProtectionTooltipShowsEveryLine: the desktop tooltip carries the
// header and every algorithm, one per line — the tooltip lays a newline out
// as a line break, so it is as tall as its lines.
func TestProtectionTooltipShowsEveryLine(t *testing.T) {
	w := newProtectionTestWindow()
	view := describeProtection(layeredProtectionForTest(t), "en")
	tip := w.protectionTooltip(view)
	if tip.Text.Text != view.text() {
		t.Fatalf("tooltip %q, want %q", readable(tip.Text.Text), readable(view.text()))
	}
	height := func(label material.LabelStyle) int {
		gtx := layout.Context{
			Ops:         new(op.Ops),
			Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
			Constraints: layout.Constraints{Max: image.Pt(1000, 1000)},
		}
		return label.Layout(gtx).Size.Y
	}
	one := height(w.protectionTooltip(protectionView{header: view.header}).Text)
	if full := height(tip.Text); 2*full < 5*one {
		t.Fatalf("the tooltip text of three lines is %dpx, of one line %dpx: the lines did not break", full, one)
	}
}

func newProtectionTestWindow() *Window {
	return &Window{
		theme:             newAppTheme(),
		language:          "en",
		msgProtectionTips: map[domain.MessageRef]*component.TipArea{},
	}
}

func protectionTestMessage(t *testing.T, mine bool, protection domain.MessageProtection, status string, deliveredAt domain.OptionalTime) service.DirectMessage {
	t.Helper()
	self, peer := domain.PeerIdentityFromWire("1111111111111111111111111111111111111111"), domain.PeerIdentityFromWire("2222222222222222222222222222222222222222")
	sender, recipient := peer, self
	if mine {
		sender, recipient = self, peer
	}
	return service.DirectMessage{
		ID: "0b7d81f2-9c48-4a6e-9d10-0000000000c1", Sender: sender, Recipient: recipient, Body: "hi",
		ReceiptStatus: status, DeliveredAt: deliveredAt, Protection: protection,
	}
}

// TestTheMarkDoesNotDependOnTheDeliveryStatus: an outgoing layered message
// carries the mark at every status the line can show, and the status beside
// it; an outgoing classic one carries the status alone.
func TestTheMarkDoesNotDependOnTheDeliveryStatus(t *testing.T) {
	w := newProtectionTestWindow()
	layered := layeredProtectionForTest(t)
	at := domain.TimeOf(time.Date(2026, 12, 12, 10, 30, 0, 0, time.UTC))
	for _, tc := range []struct {
		status      string
		deliveredAt domain.OptionalTime
	}{
		{"queued", domain.OptionalTime{}},
		{"sent", domain.OptionalTime{}},
		{"retrying", domain.OptionalTime{}},
		{"failed", domain.OptionalTime{}},
		{"expired", domain.OptionalTime{}},
		{"delivered", domain.OptionalTime{}},
		{"delivered", at},
		{"seen", domain.OptionalTime{}},
		{"seen", at},
	} {
		message := protectionTestMessage(t, true, layered, tc.status, tc.deliveredAt)
		if w.bubbleProtectionMark(message) == nil {
			t.Errorf("%s (time=%v): no mark", tc.status, tc.deliveredAt.Valid())
		}
		if w.bubbleDeliveryStatus(message, true) == nil {
			t.Errorf("%s (time=%v): no status beside the mark", tc.status, tc.deliveredAt.Valid())
		}
		if w.bubbleStatus(message, true) == nil {
			t.Errorf("%s (time=%v): no status row", tc.status, tc.deliveredAt.Valid())
		}

		classic := protectionTestMessage(t, true, domain.ClassicMessageProtection(), tc.status, tc.deliveredAt)
		if w.bubbleProtectionMark(classic) != nil {
			t.Errorf("%s: a classic message drew a mark", tc.status)
		}
		if w.bubbleStatus(classic, true) == nil {
			t.Errorf("%s: a classic message lost its status line", tc.status)
		}
	}
}

// TestIncomingStatusRowExistsOnlyForAMark: an incoming message has no
// delivery status, so its row is the mark or nothing — a classic or an
// undetermined incoming message keeps the bubble exactly as it was.
func TestIncomingStatusRowExistsOnlyForAMark(t *testing.T) {
	w := newProtectionTestWindow()
	for _, protection := range []domain.MessageProtection{domain.ClassicMessageProtection(), {}} {
		if row := w.bubbleStatus(protectionTestMessage(t, false, protection, "delivered", domain.OptionalTime{}), false); row != nil {
			t.Errorf("incoming %v message has a status row", protection)
		}
	}
	layered := protectionTestMessage(t, false, layeredProtectionForTest(t), "delivered", domain.OptionalTime{})
	if w.bubbleDeliveryStatus(layered, false) != nil {
		t.Fatal("an incoming message has a delivery status")
	}
	if w.bubbleProtectionMark(layered) == nil || w.bubbleStatus(layered, false) == nil {
		t.Fatal("an incoming layered message has no mark row")
	}
}

// TestMarkTooltipStateIsPerMessageAndDesktopOnly: the hover tooltip keeps
// its state per message, in a map that the conversation switch empties like
// every other per-message map; a touch build sets none — the long-press
// that would open it opens the message menu.
func TestMarkTooltipStateIsPerMessageAndDesktopOnly(t *testing.T) {
	w := newProtectionTestWindow()
	message := protectionTestMessage(t, false, layeredProtectionForTest(t), "", domain.OptionalTime{})
	var router input.Router
	gtx := layout.Context{
		Ops:         new(op.Ops),
		Source:      router.Source(),
		Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
		Constraints: layout.Constraints{Max: image.Pt(400, 100)},
		Now:         time.Now(),
	}
	w.bubbleStatus(message, false)(gtx)
	_, held := w.msgProtectionTips[messageRef(message)]
	if held != markTooltipOnHover {
		t.Fatalf("tooltip state held = %v on a build where hover tooltips are %v", held, markTooltipOnHover)
	}

	w.msgProtectionTips[messageRef(message)] = new(component.TipArea)
	w.lastChatPeer = message.Sender
	w.snap.ActivePeer = domain.PeerIdentityFromWire("3333333333333333333333333333333333333333")
	w.resetConversationStateOnPeerChange()
	if len(w.msgProtectionTips) != 0 {
		t.Fatalf("leaving the conversation kept %d tooltip states", len(w.msgProtectionTips))
	}
}

// TestMessageMenuStatesTheProtection: the message menu opens with the
// protection for every state — the only place classic and "not determined"
// can be read — as the header and each algorithm line, and none of it is a
// stop of the focus ring.
func TestMessageMenuStatesTheProtection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		protection domain.MessageProtection
		wantLines  int
	}{
		{"classic", domain.ClassicMessageProtection(), 1},
		{"undetermined", domain.MessageProtection{}, 0},
		{"profile 1", layeredProtectionForTest(t), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReactionHarness(t, 800)
			h.w.msgContextMsg.Protection = tc.protection
			h.frame()
			view := describeProtection(tc.protection, "en")
			if len(view.algorithms) != tc.wantLines {
				t.Fatalf("%d algorithm lines, want %d", len(view.algorithms), tc.wantLines)
			}
			shown := map[string]bool{}
			for _, node := range h.router.AppendSemantics(nil) {
				shown[readable(node.Desc.Label)] = true
			}
			for _, want := range append([]string{readable(view.header)}, readableLines(view.algorithms)...) {
				if !shown[want] {
					t.Fatalf("the menu does not show %q", want)
				}
			}
			// The ring is the quick reactions, then Reply and Copy (no
			// router, so no Delete): nothing in front of Reply but the pill.
			ring := h.w.msgMenuItems()
			quick := len(h.w.reactionRow.row.Tags(h.w.reactionRow.quick))
			if len(ring) != quick+2 || ring[quick] != event.Tag(&h.w.msgCtxReply) {
				t.Fatalf("focus ring = %d stops (%d quick reactions); want Reply right after the pill", len(ring), quick)
			}
			if !h.router.Source().Focused(ring[0]) && !h.router.Source().Focused(&h.w.msgCtxReply) {
				t.Fatal("focus left the ring's first stop for the protection line")
			}
		})
	}
}

// TestMessageMenuIsWideEnoughForTheProtectionBlock: an algorithm line holds
// no break inside its names, so a card narrower than the line does not wrap
// it at a space — it cuts it mid-name ("AES-256-GC" over "M"). The menu
// therefore asks for the width its protection block needs on one line each,
// and at that width the block is exactly its lines stacked: nothing wraps.
func TestMessageMenuIsWideEnoughForTheProtectionBlock(t *testing.T) {
	for _, lang := range []string{"en", "ru", "es", "fr"} {
		for _, protection := range []domain.MessageProtection{domain.ClassicMessageProtection(), layeredProtectionForTest(t)} {
			w := newProtectionTestWindow()
			w.language = lang
			message := protectionTestMessage(t, true, protection, "sent", domain.OptionalTime{})
			w.msgContextMsg = &message
			gtx := layout.Context{
				Ops:         new(op.Ops),
				Metric:      unit.Metric{PxPerDp: 1.5, PxPerSp: 1.5},
				Constraints: layout.Constraints{Max: image.Pt(4000, 4000)},
			}
			width := w.msgMenuWantWidthPx(gtx) - msgMenuCardChromePx(gtx)

			blockGTX := gtx
			blockGTX.Constraints = layout.Constraints{Max: image.Pt(width, 4000)}
			got := w.msgMenuProtectionLine(blockGTX, message).Size.Y

			view := describeProtection(protection, lang)
			oneLine := func(label material.LabelStyle) int {
				measure := gtx
				measure.Ops = new(op.Ops)
				measure.Constraints = layout.Constraints{Max: image.Pt(4000, 4000)}
				return label.Layout(measure).Size.Y
			}
			header := material.Caption(w.theme, view.header)
			want := gtx.Dp(unit.Dp(8)) + gtx.Dp(unit.Dp(4)) + oneLine(header)
			if view.mark != nil {
				markGTX := gtx
				markGTX.Ops = new(op.Ops)
				markGTX.Constraints = layout.Constraints{Max: image.Pt(4000, 4000)}
				want = gtx.Dp(unit.Dp(8)) + gtx.Dp(unit.Dp(4)) + max(oneLine(header), w.kit().ProtectionMark(markGTX, *view.mark).Size.Y)
			}
			for _, line := range view.algorithms {
				want += gtx.Dp(unit.Dp(2)) + oneLine(w.protectionAlgorithmLabel(line))
			}
			if got != want {
				t.Errorf("%s/%s: block is %dpx tall at the menu's %dpx, want %dpx — a line wrapped", lang, protection, got, width, want)
			}
		}
	}
}

// TestMessageMenuMarkCarriesNoNumber: the menu's header row is the icon, the
// gap and the header — no layer count beside the icon, because the numbered
// algorithm lines right under it count the layers already. The bubble keeps
// its number: there nothing else counts them. Checked on the width the menu
// asks for and on what is drawn: the first ink after the icon is the header's.
func TestMessageMenuMarkCarriesNoNumber(t *testing.T) {
	w := newProtectionTestWindow()
	view := describeProtection(layeredProtectionForTest(t), "en")
	const density = 2
	gtx := layout.Context{
		Ops:         new(op.Ops),
		Metric:      unit.Metric{PxPerDp: density, PxPerSp: density},
		Constraints: layout.Constraints{Max: image.Pt(4000, 400)},
	}
	side, gap, inset := gtx.Dp(14), gtx.Dp(unit.Dp(protectionMarkGapDp)), ui.ProtectionMarkLeadingInkPx(gtx)
	header := w.protectionHeaderLabel(view)
	widest := side + gap + header.Layout(gtx).Size.X - inset
	for _, line := range view.algorithms {
		label := w.protectionAlgorithmLabel(line)
		widest = max(widest, label.Layout(gtx).Size.X-leadingInkPx(gtx, label))
	}
	if got := w.protectionBlockNaturalWidthPx(gtx, view); got != widest {
		t.Errorf("natural width is %dpx, want %dpx: the widest row with no number beside the icon", got, widest)
	}

	const width, height = 480, 80
	window, err := headless.NewWindow(width, height)
	if err != nil {
		t.Skipf("no headless GPU context here: %v", err)
	}
	defer window.Release()
	ops := new(op.Ops)
	w.protectionHeaderRow(layout.Context{
		Ops:         ops,
		Metric:      unit.Metric{PxPerDp: density, PxPerSp: density},
		Constraints: layout.Constraints{Max: image.Pt(width, height)},
	}, view)
	if err := window.Frame(ops); err != nil {
		t.Fatalf("render frame: %v", err)
	}
	shot := image.NewRGBA(image.Rect(0, 0, width, height))
	if err := window.Screenshot(shot); err != nil {
		t.Fatalf("screenshot: %v", err)
	}
	// The icon's box spans [-inset, side-inset); whatever is drawn right of
	// it must not start before the gap is over.
	iconEnd := side - inset
	for x := iconEnd; x < width; x++ {
		if !inkInColumn(shot, x) {
			continue
		}
		if textStart := iconEnd + gap; x < textStart-1 {
			t.Fatalf("ink at x=%d right after the icon (ending at %d), before the header at %d: a number is drawn beside the icon", x, iconEnd, textStart)
		}
		return
	}
	t.Fatal("nothing drawn after the icon; the header is missing")
}

func inkInColumn(img *image.RGBA, x int) bool {
	for y := img.Bounds().Min.Y; y < img.Bounds().Max.Y; y++ {
		if _, _, _, alpha := img.At(x, y).RGBA(); alpha >= 0x2000 {
			return true
		}
	}
	return false
}
