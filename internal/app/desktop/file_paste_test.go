package desktop

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/transfer"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

type pasteCase struct {
	name        string
	file        string
	readErr     error
	keyName     key.Name
	thenEnter   key.Name
	otherEditor bool
	menuOpen    bool
	wantError   bool
	wantText    string
}

// Use Gio's key routing and editor, but supply both the native file result
// and the text response here so the tests never touch the system clipboard.
func (tc pasteCase) paste(t *testing.T, w *Window) {
	t.Helper()
	var router input.Router
	reads := 0
	frame := func() {
		gtx := composerFrame()
		gtx.Source = router.Source()
		w.handleComposerShortcuts(gtx, func() (string, error) {
			reads++
			return tc.file, tc.readErr
		})
		material.Editor(w.theme, &w.messageEditor, "").Layout(gtx)
		material.Editor(w.theme, &w.recipientEditor, "").Layout(gtx)
		router.Frame(gtx.Ops)
	}
	focus := &w.messageEditor
	if tc.otherEditor {
		focus = &w.recipientEditor
	}
	router.Source().Execute(key.FocusCmd{Tag: focus})
	frame()
	frame()
	if !router.Source().Focused(focus) {
		t.Fatal("editor did not take focus")
	}
	if tc.menuOpen {
		// The menu has opened but the focus handoff has not yet run.
		w.contextMenuPeer = w.snap.ActivePeer
	}
	if tc.keyName == "" {
		tc.keyName = "V"
	}
	router.Queue(
		key.Event{Name: tc.keyName, Modifiers: key.ModShortcut, State: key.Press},
		key.Event{Name: tc.keyName, Modifiers: key.ModShortcut, State: key.Release},
	)
	if tc.thenEnter != "" {
		router.Queue(key.Event{Name: tc.thenEnter, State: key.Press})
	}
	frame()
	wantReads := 1
	if tc.otherEditor || tc.menuOpen {
		wantReads = 0
	}
	if reads != wantReads {
		t.Errorf("file clipboard reads = %d, want %d", reads, wantReads)
	}
	if requested := router.ClipboardRequested(); requested != (tc.wantText != "") {
		t.Fatalf("Gio text clipboard requested = %v, want %v", requested, tc.wantText != "")
	}
	if tc.wantText != "" {
		router.Queue(transfer.DataEvent{
			Type: "application/text",
			Open: func() io.ReadCloser { return io.NopCloser(strings.NewReader(tc.wantText)) },
		})
		frame()
	}
}

func TestFilePasteShortcut(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "план #2.txt")
	if err := os.WriteFile(path, []byte("contents"), 0600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []pasteCase{
		{name: "file", file: path},
		{name: "Russian layout", keyName: "М", file: path},
		// A path copied as text must remain text, even if the file exists.
		{name: "plain text", wantText: path},
		{name: "text pending then return", wantText: "hello", thenEnter: key.NameReturn},
		{name: "focus outside composer", file: path, otherEditor: true, wantText: "recipient"},
		{name: "context menu", file: path, menuOpen: true},
		{name: "missing file", file: filepath.Join(dir, "missing"), wantError: true},
		{name: "directory", file: dir, wantError: true},
		{name: "empty file", file: empty, wantError: true},
		{name: "clipboard error", readErr: errors.New("cannot read file list"), wantError: true},
		{name: "invalid paste then enter", file: dir, wantError: true, thenEnter: key.NameEnter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newIdentityLayoutTestWindow(t)
			w.router = newClosedTestRouter(t)
			peer := domaintest.ID("recipient")
			w.snap.ActivePeer, w.draftPeer = peer, peer
			w.peerForgetEpoch = map[domain.PeerIdentity]uint64{peer: 3}
			old := filepath.Join(dir, "previous.txt")
			w.attachedFile = old
			w.messageEditor.SetText("draft")
			w.messageEditor.SetCaret(1, 4)

			tc.paste(t, w)

			wantCaption, wantFile, wantStatus, wantGen := "draft", old, "", uint64(0)
			switch {
			case tc.otherEditor:
				if got := w.recipientEditor.Text(); got != tc.wantText {
					t.Errorf("recipient editor = %q, want %q", got, tc.wantText)
				}
			case tc.wantText != "":
				wantCaption = "d" + tc.wantText + "t"
			case tc.wantError:
				wantStatus = w.t("file.paste_failed")
			case !tc.menuOpen:
				wantFile, wantGen = path, 1
			}
			if got := w.messageEditor.Text(); got != wantCaption {
				t.Errorf("caption = %q, want %q", got, wantCaption)
			}
			if w.attachedFile != wantFile || w.attachGen[peer] != wantGen {
				t.Errorf("attachment = %q, generation %d, want %q, generation %d",
					w.attachedFile, w.attachGen[peer], wantFile, wantGen)
			}
			if status := w.router.Snapshot().SendStatus; status != wantStatus {
				t.Errorf("status = %q, want %q", status, wantStatus)
			}
		})
	}
}

func TestClipboardFileFromURIList(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		want    string
		wantErr bool
	}{
		{name: "escaped name", data: "# comment\r\n\r\nfile:///tmp/%D1%8F%20%23+1.txt\r\n", want: "/tmp/я #+1.txt"},
		{name: "localhost", data: "file://localhost/tmp/local", want: "/tmp/local"},
		{name: "web link", data: "https://example.org/file.txt"},
		{name: "remote host", data: "file://server/tmp/remote", wantErr: true},
		{name: "multiple files", data: "file:///tmp/a\nfile:///tmp/b\n", wantErr: true},
		{name: "malformed escape", data: "file:///tmp/%ZZ", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := clipboardFileFromURIList(tc.data)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("got (%q, %v), want path %q, error = %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
