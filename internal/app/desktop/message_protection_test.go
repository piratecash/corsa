package desktop

import (
	"image"
	"strings"
	"testing"
	"time"

	"gioui.org/io/event"
	"gioui.org/io/input"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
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

// readable drops the word joiners that keep the algorithm name on one line
// and turns the no-break spaces that keep a number with its unit back into
// spaces, so an expected phrase can be written the way a person reads it.
func readable(phrase string) string {
	return strings.NewReplacer("\u2060", "", "\u00a0", " ").Replace(phrase)
}

// TestProtectionViewPerState: what the chat shows for each protection — a
// mark only for more than one layer, and a phrase for every state, because
// the message menu is where classic and "not determined" are told apart.
func TestProtectionViewPerState(t *testing.T) {
	layered := layeredProtectionForTest(t)
	for _, tc := range []struct {
		name       string
		lang       string
		protection domain.MessageProtection
		wantMark   bool
		wantPhrase string
	}{
		{"classic", "en", domain.ClassicMessageProtection(), false, "Protection: classic (1 layer)"},
		{"undetermined", "en", domain.MessageProtection{}, false, "Protection: not determined"},
		{"profile 1", "en", layered, true, "Protection: 2 layers — classic + ML-KEM-768 (profile 1)"},
		{"classic ru", "ru", domain.ClassicMessageProtection(), false, "Защита: классика (1 слой)"},
		{"undetermined ru", "ru", domain.MessageProtection{}, false, "Защита: не определена"},
		{"profile 1 ru", "ru", layered, true, "Защита: 2 слоя — классика + ML-KEM-768 (профиль 1)"},
		{"profile 1 fr", "fr", layered, true, "Protection : 2 couches — classique + ML-KEM-768 (profil 1)"},
		{"profile 1 zh", "zh", layered, true, "保护：2 层 — 经典 + ML-KEM-768（配置 1）"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := describeProtection(tc.protection, tc.lang)
			if got := readable(view.phrase); got != tc.wantPhrase {
				t.Fatalf("phrase = %q, want %q", got, tc.wantPhrase)
			}
			if (view.mark != nil) != tc.wantMark {
				t.Fatalf("mark = %+v, want present=%v", view.mark, tc.wantMark)
			}
			if view.mark == nil {
				return
			}
			want := ui.ProtectionMark{Layers: 2, Origin: ui.ProtectionBuiltin, Description: view.phrase}
			if *view.mark != want {
				t.Fatalf("mark = %+v, want %+v", *view.mark, want)
			}
		})
	}
}

// TestProtectionPhraseKeepsTheAlgorithmNameWhole: the menu wraps its text,
// and "ML-KEM-768" broken at a hyphen reads as two names.
func TestProtectionPhraseKeepsTheAlgorithmNameWhole(t *testing.T) {
	view := describeProtection(layeredProtectionForTest(t), "en")
	if !strings.Contains(view.phrase, "ML\u2060-\u2060KEM\u2060-\u2060768") {
		t.Fatalf("phrase %q leaves a break opportunity inside the algorithm name", view.phrase)
	}
}

// TestProtectionPhraseKeepsQuantitiesWhole: the menu is narrow and wraps the
// phrase, and a line that ends in "(1" with "layer)" below reads as broken.
// A number stays with its unit and a parenthesised part stays whole, in
// every language and every state.
func TestProtectionPhraseKeepsQuantitiesWhole(t *testing.T) {
	layered := layeredProtectionForTest(t)
	for _, language := range supportedLanguages {
		lang := language.Code
		phrases := []string{
			describeProtection(domain.ClassicMessageProtection(), lang).phrase,
			describeProtection(domain.MessageProtection{}, lang).phrase,
			describeProtection(layered, lang).phrase,
		}
		for _, layers := range []int{1, 2, 3, 5, 11} {
			phrases = append(phrases, translateCount(lang, "chat.protection.custom", layers, "Paranoid"))
		}
		for _, phrase := range phrases {
			if breakInsideParentheses(phrase) || breakAfterDigit(phrase) {
				t.Errorf("%s: %q leaves a line break between a number and its unit or inside parentheses", lang, phrase)
			}
		}
	}
}

func breakInsideParentheses(phrase string) bool {
	depth := 0
	for _, r := range phrase {
		switch r {
		case '(', '（':
			depth++
		case ')', '）':
			depth--
		case ' ':
			if depth > 0 {
				return true
			}
		}
	}
	return false
}

// breakAfterDigit reports a plain space right after a standalone number — a
// quantity whose unit follows. Digits that end a name (the "768" of
// ML-KEM-768) are not a quantity, and a break after the name is fine.
func breakAfterDigit(phrase string) bool {
	runes := []rune(phrase)
	isDigit := func(r rune) bool { return r >= '0' && r <= '9' }
	for start := 0; start < len(runes); start++ {
		if !isDigit(runes[start]) || (start > 0 && isDigit(runes[start-1])) {
			continue
		}
		end := start
		for end < len(runes) && isDigit(runes[end]) {
			end++
		}
		standalone := start == 0 || strings.ContainsRune("  (（", runes[start-1])
		if standalone && end < len(runes) && runes[end] == ' ' {
			return true
		}
	}
	return false
}

// TestCustomProfilePhrase: no data produces a custom profile yet, but its
// sentence is in every catalogue and takes the layer count and the name.
func TestCustomProfilePhrase(t *testing.T) {
	for _, tc := range []struct {
		lang   string
		layers int
		want   string
	}{
		{"en", 2, "Protection: 2 layers — custom profile “Paranoid”"},
		{"ru", 3, "Защита: 3 слоя — собственный профиль «Paranoid»"},
		{"ru", 5, "Защита: 5 слоёв — собственный профиль «Paranoid»"},
		{"fr", 2, "Protection : 2 couches — profil personnalisé « Paranoid »"},
	} {
		if got := readable(translateCount(tc.lang, "chat.protection.custom", tc.layers, "Paranoid")); got != tc.want {
			t.Errorf("%s/%d: %q, want %q", tc.lang, tc.layers, got, tc.want)
		}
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
// protection sentence for every state — the only place classic and "not
// determined" can be read — and the line is not a stop of the focus ring.
func TestMessageMenuStatesTheProtection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		protection domain.MessageProtection
	}{
		{"classic", domain.ClassicMessageProtection()},
		{"undetermined", domain.MessageProtection{}},
		{"profile 1", layeredProtectionForTest(t)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newReactionHarness(t, 800)
			h.w.msgContextMsg.Protection = tc.protection
			h.frame()
			want := describeProtection(tc.protection, "en").phrase
			found := false
			for _, node := range h.router.AppendSemantics(nil) {
				if node.Desc.Label == want {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("the menu does not state %q", readable(want))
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
