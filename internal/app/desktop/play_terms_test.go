package desktop

import (
	"image"
	"path/filepath"
	"testing"

	"gioui.org/f32"
	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/pointer"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/service"
)

func newPlayTermsWindow(t *testing.T) *Window {
	t.Helper()
	w := newIdentityLayoutTestWindow(t)
	w.googlePlay = true
	w.router = newClosedTestRouter(t)
	w.prefs = &Preferences{path: filepath.Join(t.TempDir(), "profile.json")}
	w.snap.ActivePeer = domaintest.ID("chat")
	w.uiOpClosed = true
	return w
}

func TestPlayTermsFirstSend(t *testing.T) {
	w := newPlayTermsWindow(t)
	gtx := layout.Context{Ops: new(op.Ops)}
	w.messageEditor.SetText("  ")
	w.triggerSend(gtx)
	if w.playTerms != nil {
		t.Fatal("empty draft opened terms")
	}

	w.messageEditor.SetText("draft")
	w.replyToMsg = &service.DirectMessage{ID: "original"}
	w.triggerSend(gtx)
	d := w.playTerms
	if d == nil || d.checked || w.topNavigationDismissTarget(gtx) != dismissPlayTerms {
		t.Fatal("first send should open unchecked terms above chat")
	}
	d.send.Click()
	w.handleActions(gtx)
	d.ack.Click()
	d.send.Click()
	w.handleActions(gtx)
	if w.playTerms != d || !d.checked || !w.needsPlayTerms() {
		t.Fatal("pressing Send while disabled accepted the terms")
	}
	d.cancel.Click()
	w.handleActions(gtx)
	if w.playTerms != nil || w.messageEditor.Text() != "draft" || w.replyToMsg == nil || !w.needsPlayTerms() {
		t.Fatal("cancel lost draft or confirmed terms")
	}

	w.attachedFile = "example.png"
	w.triggerSend(gtx)
	d = w.playTerms
	if d == nil || d.checked || w.attachedFile == "" {
		t.Fatal("file send should start with fresh consent and preserve the attachment")
	}
	d.ack.Click()
	w.handleActions(gtx)
	d.send.Click()
	w.handleActions(gtx)
	if w.playTerms != nil || w.needsPlayTerms() || w.attachedFile != "" || w.messageEditor.Text() != "" || w.replyToMsg != nil {
		t.Fatal("confirmation did not resume the file send")
	}
	saved, err := LoadPreferences(w.prefs.path)
	if err != nil {
		t.Fatal(err)
	}
	w.prefs = saved
	w.snap.ActivePeer = domaintest.ID("another chat")
	w.messageEditor.SetText("next message")
	w.triggerSend(gtx)
	if w.needsPlayTerms() || w.playTerms != nil {
		t.Fatal("accepted terms prompted again after reload in another chat")
	}
}

func TestPlayTermsBuildAndVersion(t *testing.T) {
	w := newPlayTermsWindow(t)
	w.googlePlay = false
	w.messageEditor.SetText("message")
	w.triggerSend(layout.Context{Ops: new(op.Ops)})
	if w.playTerms != nil || w.needsPlayTerms() || w.prefs.AcceptedPlayTerms != "" {
		t.Fatal("non-Play build asked for or recorded consent")
	}
	w.googlePlay = true
	w.prefs.AcceptedPlayTerms = "old"
	if !w.needsPlayTerms() {
		t.Fatal("old rules should require new consent")
	}
}

func TestPlayTermsSaveFailureAndChangedDraft(t *testing.T) {
	w := newPlayTermsWindow(t)
	gtx := layout.Context{Ops: new(op.Ops)}
	w.prefs.path = t.TempDir() // a directory cannot be overwritten as a file
	w.attachedFile = "original.png"
	w.triggerSend(gtx)
	d := w.playTerms
	d.ack.Click()
	w.handleActions(gtx)
	d.send.Click()
	w.handleActions(gtx)
	if !d.saveFailed || !w.needsPlayTerms() || w.attachedFile == "" {
		t.Fatal("failed save accepted terms or sent the file")
	}
	w.prefs.path = filepath.Join(w.prefs.path, "profile.json")
	w.attachedFile = "changed.png"
	d.send.Click()
	w.handleActions(gtx)
	if w.playTerms != nil || w.needsPlayTerms() || w.attachedFile != "changed.png" {
		t.Fatal("accepted terms should never send a different attachment")
	}
}

func TestPlayTermsConsole(t *testing.T) {
	w := newPlayTermsWindow(t)
	c := newConsoleModal(w)
	for _, command := range []string{"send_dm peer hello", `{"type":"sendDm","body":"hello"}`, "sendFileAnnounce to=peer"} {
		c.consoleEditor.SetText(command)
		c.submitConsoleCommand()
		if w.playTerms == nil || c.consoleEditor.Text() != command || len(c.commandHistory) != 0 {
			t.Fatalf("console dispatched %q without consent", command)
		}
		w.dismissPlayTerms()
	}
}

func TestPlayTermsTouchAndBack(t *testing.T) {
	for _, lang := range supportedLanguages {
		t.Run(lang.Code, func(t *testing.T) {
			w := newPlayTermsWindow(t)
			w.language = lang.Code
			var router input.Router
			size := image.Pt(320, 568)
			sent := 0
			prompt := func() { w.promptPlayTerms(func(layout.Context) { sent++ }) }
			frame := func() {
				gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(),
					Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Exact(size)}
				w.handleActions(gtx)
				w.layoutPlayTerms(gtx)
				router.Frame(gtx.Ops)
			}
			tap := func(label string) {
				t.Helper()
				for _, node := range router.AppendSemantics(nil) {
					if node.Desc.Label != label || node.Desc.Bounds.Empty() {
						continue
					}
					p := node.Desc.Bounds.Min.Add(node.Desc.Bounds.Size().Div(2))
					at := f32.Pt(float32(p.X), float32(p.Y))
					router.Queue(pointer.Event{Source: pointer.Touch, Kind: pointer.Press, Position: at},
						pointer.Event{Source: pointer.Touch, Kind: pointer.Release, Position: at})
					frame()
					return
				}
				t.Fatalf("no visible control %q", label)
			}
			prompt()
			frame()
			router.Queue(key.Event{Name: key.NameBack, State: key.Press})
			frame()
			if w.playTerms != nil || sent != 0 || !w.needsPlayTerms() {
				t.Fatal("Back should cancel without sending")
			}
			prompt()
			frame()
			tap(w.t("terms.accept"))
			if w.playTerms == nil || !w.playTerms.checked || sent != 0 {
				t.Fatal("tapping the checkbox should only enable Send")
			}
			// The longer text needs to scroll independently of consent and
			// both actions, including after rotating a small phone.
			size = image.Pt(568, 320)
			frame()
			list := &w.playTerms.list
			if list.Position.Count == 0 || !list.Position.BeforeEnd {
				t.Fatal("expected a scrollable rules body in landscape")
			}
			list.ScrollBy(1)
			frame()
			if list.Position.BeforeEnd || list.Position.Offset <= 0 {
				t.Fatal("could not reach the end of the rules")
			}
			tap(w.t("terms.accept"))
			if w.playTerms == nil || w.playTerms.checked {
				t.Fatal("could not uncheck consent")
			}
			tap(w.t("terms.accept"))
			tap(w.t("terms.send"))
			if sent != 1 || w.playTerms != nil || w.needsPlayTerms() {
				t.Fatal("expected exactly one confirmed send")
			}
		})
	}
}
