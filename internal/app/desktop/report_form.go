package desktop

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"strings"
	"time"

	"gioui.org/io/event"
	"gioui.org/io/key"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/paint"
	"gioui.org/widget"
	"gioui.org/x/explorer"
)

// One form per contact-menu invocation. The UI goroutine owns all mutable
// state. Each worker replies only to the channel created for that request.
type reportForm struct {
	reason, email                widget.Editor
	attach, refresh, send, close widget.Clickable
	blockToggle                  widget.Clickable
	offerBlock, block            bool
	tiles                        [reportColumns * reportRows]widget.Clickable
	selected                     reportTiles
	attachment                   *reportAttachment
	challenge                    *reportChallenge
	sample, grid                 paint.ImageOp
	verifying, sent              bool
	status                       string
	transport                    http.RoundTripper
	cancel                       context.CancelFunc
	pending                      <-chan reportResult
	picking                      <-chan reportPick
}

func (w *Window) newReportForm() *reportForm {
	list := w.client.UserBlocks()
	offerBlock := list != nil && !list.Contains(w.contextMenuPeer)
	return &reportForm{
		reason:     widget.Editor{MaxLen: reportReasonLimit},
		email:      widget.Editor{SingleLine: true, MaxLen: 255, InputHint: key.HintEmail},
		offerBlock: offerBlock,
		block:      offerBlock,
	}
}

func (f *reportForm) canAdvance() bool {
	return f.picking == nil && validReportReason(f.reason.Text())
}

func (f *reportForm) stop() {
	if f.cancel != nil {
		f.cancel()
	}
	f.pending, f.cancel = nil, nil
	f.challenge = nil
	f.sample, f.grid = paint.ImageOp{}, paint.ImageOp{}
	f.selected = reportTiles{}
}

func (f *reportForm) edit() {
	f.stop()
	f.verifying, f.status = false, ""
}

func (d *reportConfirmation) draft() reportSubmission {
	f := d.form
	return reportSubmission{peer: d.peer, reason: strings.TrimSpace(f.reason.Text()),
		email: strings.TrimSpace(f.email.Text()), attachment: f.attachment}
}

func (w *Window) startReportRequest(d *reportConfirmation, submission *reportSubmission) {
	f := d.form
	if f.pending != nil || f.sent || f.picking != nil || !w.beginUIOp() {
		return
	}
	f.stop()
	f.verifying = true
	f.status = "report.loading"
	if submission != nil {
		f.status = "report.sending"
	}
	d.list.Position = layout.Position{}
	ctx, cancel := w.uiOpContext()
	ch := make(chan reportResult, 1)
	f.cancel, f.pending = cancel, ch
	transport := f.transport
	go func() {
		defer w.endUIOp()
		defer cancel()
		ch <- postReport(ctx, transport, submission)
		w.invalidate()
	}()
}

type reportPick struct {
	file   *reportAttachment
	failed bool
}

func (w *Window) chooseReportImage(f *reportForm) {
	picker := w.fileExplorer
	ch := make(chan reportPick, 1)
	f.picking = ch
	f.status = ""
	go func() {
		if !w.pickerAllowed("report") {
			return
		}
		// Gio maps the extensions to MIME types before opening Android's
		// picker. Go's built-in table omits HEIC and HEIF.
		for _, ext := range []string{"heic", "heif"} {
			if mime.TypeByExtension("."+ext) == "" {
				_ = mime.AddExtensionType("."+ext, "image/"+ext)
			}
		}
		rc, err := picker.ChooseFile(".png", ".jpg", ".jpeg", ".heic", ".heif")
		if err != nil {
			ch <- reportPick{failed: !errors.Is(err, explorer.ErrUserDecline)}
			w.invalidate()
			return
		}
		if !w.beginUIOp() {
			_ = rc.Close()
			return
		}
		defer w.endUIOp()
		defer func() { _ = rc.Close() }()
		file := readReportImage(rc)
		ch <- reportPick{file: file, failed: file == nil}
		w.invalidate()
	}()
}

func (w *Window) pollReport(d *reportConfirmation) {
	f := d.form
	select {
	case pick := <-f.picking:
		f.picking, f.attachment = nil, pick.file
		if pick.failed {
			f.status = "report.imageError"
			d.list.Position = layout.Position{}
		}
	case result := <-f.pending:
		f.stop()
		f.status = result.status
		d.list.Position = layout.Position{}
		switch {
		case result.sent:
			f.sent, f.verifying = true, false
			f.status = "report.sent"
			if f.block {
				if w.setUserBlocked(d.peer, true) {
					f.status = "report.sentBlocked"
				} else {
					f.status = "report.sentBlockFailed"
				}
			}
			f.attachment = nil
			f.reason.SetText("")
			f.email.SetText("")
		case result.challenge != nil:
			f.challenge = result.challenge
			f.sample = paint.NewImageOp(f.challenge.sample)
			f.grid = paint.NewImageOp(f.challenge.grid)
		case result.status == "report.invalid" || result.status == "report.imageError":
			f.verifying = false
		}
	default:
	}
}

func (w *Window) handleReportForm(gtx layout.Context, d *reportConfirmation) {
	w.pollReport(d)
	f := d.form
	items := []event.Tag{&f.close}
	switch {
	case f.sent:
		items = append(items, &d.cancel)
	case !f.verifying:
		// The footer is measured before the editors. Consume pending edits
		// first so Next reflects the current text even on a single keystroke.
		for _, editor := range []*widget.Editor{&f.reason, &f.email} {
			for {
				ev, ok := editor.Update(gtx)
				if !ok {
					break
				}
				if _, changed := ev.(widget.ChangeEvent); changed && f.status == "report.invalid" {
					f.status = ""
				}
			}
		}
		items = []event.Tag{&f.reason, &f.email, &f.attach}
		if f.canAdvance() {
			items = append(items, &d.open)
		}
		items = append(items, &d.cancel, &f.close)
	case f.pending == nil:
		if f.challenge != nil {
			for i := range f.tiles {
				items = append(items, &f.tiles[i])
			}
			if f.offerBlock {
				items = append(items, &f.blockToggle)
			}
			if f.selected != (reportTiles{}) {
				items = append(items, &f.send)
			}
		}
		items = append(items, &f.refresh, &d.cancel)
	default:
		items = append(items, &d.cancel)
	}
	if f.close.Clicked(gtx) {
		w.closePeerMenu()
		w.invalidate()
		return
	}
	if d.focus.drive(gtx, items, menuNavKeys{Tab: true}) || d.cancel.Clicked(gtx) {
		w.escapePeerMenu()
		return
	}
	if f.sent || f.pending != nil || f.picking != nil {
		return
	}
	if !f.verifying {
		if f.attach.Clicked(gtx) {
			if f.attachment != nil {
				f.attachment = nil
			} else {
				w.chooseReportImage(f)
			}
			return
		}
		if d.open.Clicked(gtx) && f.canAdvance() {
			if !d.draft().validDraft() {
				f.status = "report.invalid"
				d.list.Position = layout.Position{}
				return
			}
			gtx.Execute(key.FocusCmd{})
			w.startReportRequest(d, nil)
		}
		return
	}
	if f.refresh.Clicked(gtx) {
		w.startReportRequest(d, nil)
		return
	}
	if f.challenge == nil {
		return
	}
	if !time.Now().Before(f.challenge.expires) {
		f.stop()
		f.status = "report.retryCaptcha"
		d.list.Position = layout.Position{}
		return
	}
	gtx.Execute(op.InvalidateCmd{At: f.challenge.expires})
	for f.offerBlock && f.blockToggle.Clicked(gtx) {
		f.block = !f.block
	}
	for i := range f.tiles {
		for f.tiles[i].Clicked(gtx) {
			f.selected[i] = !f.selected[i]
		}
	}
	if f.send.Clicked(gtx) && f.selected != (reportTiles{}) {
		s := d.draft()
		s.captchaID, s.answer = f.challenge.id, f.selected.answer()
		w.startReportRequest(d, &s)
	}
}
