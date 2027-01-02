package desktop

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"gioui.org/io/clipboard"
	"gioui.org/layout"
)

var errClipboardFile = errors.New("expected one local file on the clipboard")

// The platform reader only looks for file formats. For everything else,
// request text exactly as widget.Editor would, leaving selection, undo and
// caret handling to Gio. Report whether a file was attached immediately.
func (w *Window) pasteIntoComposer(gtx layout.Context, readFile func() (string, error)) bool {
	peer := w.snap.ActivePeer
	var path string
	var err error
	if !peer.IsZero() {
		path, err = readFile()
	}
	if err == nil && path == "" {
		gtx.Execute(clipboard.ReadCmd{Tag: &w.messageEditor})
		return false
	}
	if err != nil || !validClipboardFile(path) {
		w.router.SetSendStatus(w.t("file.paste_failed"))
		return false
	}
	w.applyPendingAttach(pendingAttachMsg{peer: peer, epoch: w.peerForgetEpoch[peer], path: path})
	w.router.SetSendStatusIfCurrent(w.t("file.paste_failed"), "")
	return true
}

func validClipboardFile(path string) bool {
	// Staged copies belong exclusively to their original draft or retry.
	if !filepath.IsAbs(path) || isStagedAttachment(path) {
		return false
	}
	info, err := os.Lstat(path)
	return err == nil && info.Mode().IsRegular() && info.Size() > 0
}

// clipboardFileFromURIList parses a file URL from Finder or an explicit
// text/uri-list offer. Browsers also offer web links in this format.
func clipboardFileFromURIList(data string) (string, error) {
	var path string
	count := 0
	for line := range strings.SplitSeq(data, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		count++
		if len(line) < 5 || !strings.EqualFold(line[:5], "file:") {
			continue
		}
		u, err := url.Parse(line)
		if err != nil || u.User != nil || (u.Host != "" && !strings.EqualFold(u.Host, "localhost")) ||
			!strings.HasPrefix(u.Path, "/") || strings.ContainsRune(u.Path, 0) ||
			u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return "", errClipboardFile
		}
		path = u.Path
	}
	if path != "" && count != 1 {
		return "", errClipboardFile
	}
	return path, nil
}
