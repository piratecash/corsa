package desktop

import (
	"image"
	"testing"
	"unicode/utf8"

	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/core/domain"
)

// pqStatusKeys are the bubble's terminal statuses this feature adds.
var pqStatusKeys = []string{"chat.status.not_delivered", "chat.status.not_sent"}

// pqMenuItemKeys are the menu items this feature adds.
var pqMenuItemKeys = []string{
	"context.send_without_pq", "context.send_without_pq_through", "context.resend_without_pq",
	"context.pq_mark", "context.pq_unmark", "context.pq_release",
}

// TestPQLabelsFitAPhone: a status sits beside the time in the bubble's status
// line and a menu item in a card a phone screen holds, so both are budgeted
// in characters — twenty for a status and about twenty-eight for an item, in
// Russian, the longest of the reviewed languages. The item budget carries two
// characters of slack: "Без PQ — это и все предыдущие" is the owner's
// reviewed wording at 29.
func TestPQLabelsFitAPhone(t *testing.T) {
	const statusBudget, itemBudget = 20, 30
	for _, key := range pqStatusKeys {
		if n := utf8.RuneCountInString(translate("ru", key)); n > statusBudget {
			t.Errorf("status %s is %d characters in Russian, budget %d", key, n, statusBudget)
		}
	}
	for _, key := range pqMenuItemKeys {
		if n := utf8.RuneCountInString(translate("ru", key)); n > itemBudget {
			t.Errorf("item %s is %d characters in Russian, budget %d", key, n, itemBudget)
		}
	}
}

// TestPQMenuItemsWrapAtMostOnceOnAPhone: in the card it is drawn in — the
// message menu at the width it asks for over a post-quantum message, the
// contact menu at its fixed width — on a phone's density, every new item
// takes at most two lines in every language. A third would push the menu's
// last items off a short screen.
func TestPQMenuItemsWrapAtMostOnceOnAPhone(t *testing.T) {
	const density = 2.75
	measure := func(w *Window) layout.Context {
		return layout.Context{
			Ops:         new(op.Ops),
			Metric:      unit.Metric{PxPerDp: density, PxPerSp: density},
			Constraints: layout.Constraints{Max: image.Pt(100000, 100000)},
		}
	}
	messageItems := []string{"context.send_without_pq", "context.send_without_pq_through", "context.resend_without_pq"}
	contactItems := []string{"context.pq_mark", "context.pq_unmark", "context.pq_release"}
	for _, option := range supportedLanguages {
		w := newProtectionTestWindow()
		w.language = option.Code
		message := protectionTestMessage(t, true, layeredProtectionForTest(t), "awaiting_key", domain.OptionalTime{})
		w.msgContextMsg = &message
		gtx := measure(w)
		gtx.Locale = textLocale(option.Code)
		itemInsets := 2 * gtx.Dp(unit.Dp(12))
		messageText := w.msgMenuWantWidthPx(gtx) - msgMenuCardChromePx(gtx) - itemInsets
		contactText := gtx.Dp(unit.Dp(220)) - 2*gtx.Dp(unit.Dp(7)) - itemInsets
		check := func(key string, width int) {
			text := translate(option.Code, key)
			oneLine := material.Body2(w.theme, text).Layout(gtx).Size.Y
			wrapped := gtx
			wrapped.Constraints = layout.Constraints{Max: image.Pt(width, 100000)}
			// Rounded to the nearest line: the lines of a paragraph are laid
			// out on whole pixels and may come to a pixel over a multiple.
			height := material.Body2(w.theme, text).Layout(wrapped).Size.Y
			if lines := (height + oneLine/2) / oneLine; lines > 2 {
				t.Errorf("%s/%s takes %d lines in its %dpx menu", option.Code, key, lines, width)
			}
		}
		for _, key := range messageItems {
			check(key, messageText)
		}
		for _, key := range contactItems {
			check(key, contactText)
		}
	}
}
