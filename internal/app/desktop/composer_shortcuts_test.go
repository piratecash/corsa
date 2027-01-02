package desktop

import (
	"io"
	"strings"
	"testing"

	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/transfer"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

// Exercise the actual editor after shortcut handling, including Gio's own
// handling of selection, clipboard, undo, redo and Shift+Enter.
func focusedComposer(t *testing.T, w *Window) (*input.Router, func(...key.Event)) {
	t.Helper()
	var router input.Router
	frame := func(keys ...key.Event) {
		for _, k := range keys {
			router.Queue(k)
		}
		gtx := composerFrame()
		gtx.Source = router.Source()
		w.handleComposerShortcuts(gtx, func() (string, error) {
			t.Fatal("editing shortcut read the file clipboard")
			return "", nil
		})
		w.messageInputCard(gtx, domain.PeerIdentity{}, 300, 40)
		router.Frame(gtx.Ops)
	}
	router.Source().Execute(key.FocusCmd{Tag: &w.messageEditor})
	frame()
	frame()
	if !router.Source().Focused(&w.messageEditor) {
		t.Fatal("message editor did not take focus")
	}
	return &router, frame
}

func TestComposerEditShortcuts(t *testing.T) {
	const draft = "Привет 👋\nline two e\u0301!"
	for _, tc := range []struct {
		name              string
		mod               key.Modifiers
		all, copyKey, cut key.Name
	}{
		{"Ctrl", key.ModCtrl, "A", "C", "X"},
		{"Ctrl Russian", key.ModCtrl, "Ф", "С", "Ч"},
		{"platform", key.ModShortcut, "A", "C", "X"},
		{"platform Russian", key.ModShortcut, "Ф", "С", "Ч"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newIdentityLayoutTestWindow(t)
			e := &w.messageEditor
			e.SetText(draft)
			e.SetCaret(3, 1)
			router, frame := focusedComposer(t, w)
			press := func(name key.Name) key.Event {
				return key.Event{Name: name, Modifiers: tc.mod, State: key.Press}
			}
			frame(press(tc.all), press(tc.copyKey))
			if got := e.SelectedText(); got != draft {
				t.Fatalf("Select All selected %q, want %q", got, draft)
			}
			if _, data, ok := router.WriteClipboard(); !ok || string(data) != draft || e.Text() != draft {
				t.Fatalf("Copy wrote %q, draft %q", data, e.Text())
			}
			frame(press(tc.cut))
			if _, data, ok := router.WriteClipboard(); !ok || string(data) != draft || e.Text() != "" {
				t.Fatalf("Cut wrote %q, draft %q", data, e.Text())
			}
			frame(key.Event{Name: "Z", Modifiers: key.ModShortcut, State: key.Press})
			if e.Text() != draft {
				t.Fatalf("Undo after Cut = %q", e.Text())
			}
			frame(key.Event{Name: "Z", Modifiers: key.ModShortcut | key.ModShift, State: key.Press})
			if e.Text() != "" {
				t.Fatalf("Redo after Cut = %q", e.Text())
			}
		})
	}
}

func TestComposerSelectAllThenPaste(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	w.messageEditor.SetText("first\nsecond")
	router, frame := focusedComposer(t, w)
	// With no peer, paste goes directly to Gio's text clipboard.
	frame(key.Event{Name: "Ф", Modifiers: key.ModCtrl, State: key.Press},
		key.Event{Name: "М", Modifiers: key.ModCtrl, State: key.Press})
	if !router.ClipboardRequested() {
		t.Fatal("Ctrl+V did not request text")
	}
	router.Queue(transfer.DataEvent{
		Type: "application/text",
		Open: func() io.ReadCloser { return io.NopCloser(strings.NewReader("новый текст")) },
	})
	frame()
	if got := w.messageEditor.Text(); got != "новый текст" {
		t.Fatalf("paste replaced the wrong range: %q", got)
	}
}

func TestComposerUndoDoesNotCrossConversations(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	a, b := domaintest.ID("a"), domaintest.ID("b")
	w.snap.ActivePeer = a
	w.swapComposerDraftOnPeerChange()
	w.messageEditor.Insert("Only for A")
	_, frame := focusedComposer(t, w)
	w.snap.ActivePeer = b
	w.swapComposerDraftOnPeerChange()
	frame()
	frame(key.Event{Name: "Z", Modifiers: key.ModShortcut, State: key.Press})
	if got := w.messageEditor.Text(); got != "" {
		t.Fatalf("Undo in B restored %q", got)
	}
	w.snap.ActivePeer = a
	w.swapComposerDraftOnPeerChange()
	if got := w.messageEditor.Text(); got != "Only for A" {
		t.Fatalf("A's draft = %q", got)
	}
	frame(key.Event{Name: "A", Modifiers: key.ModCtrl, State: key.Press})
	if got := w.messageEditor.SelectedText(); got != "Only for A" {
		t.Fatalf("selection after returning to A = %q", got)
	}
	w.forgetPeerComposerState(a, true)
	frame(key.Event{Name: "Z", Modifiers: key.ModShortcut, State: key.Press})
	if got := w.messageEditor.Text(); got != "" {
		t.Fatalf("Undo restored a removed conversation's draft: %q", got)
	}
}

func TestComposerSelectionAndNewline(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	e := &w.messageEditor
	e.SetText("hello")
	e.SetCaret(1, 4)
	router, frame := focusedComposer(t, w)
	frame(key.Event{Name: "A", Modifiers: key.ModCtrl, State: key.Release},
		key.Event{Name: "Ф", Modifiers: key.ModCtrl | key.ModAlt, State: key.Press})
	if got := e.SelectedText(); got != "ell" {
		t.Fatalf("unrelated key changed selection to %q", got)
	}
	frame(key.Event{Name: key.NameReturn, Modifiers: key.ModShift, State: key.Press})
	if got := e.Text(); got != "h\no" {
		t.Fatalf("Shift+Return = %q", got)
	}
	frame(key.Event{Name: "X", Modifiers: key.ModShortcut, State: key.Press})
	if _, _, ok := router.WriteClipboard(); ok || e.Text() != "h\no" {
		t.Error("Cut with no selection changed the clipboard or draft")
	}
}
