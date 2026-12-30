package desktop

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"image"
	"image/png"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"gioui.org/f32"
	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/pointer"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

type reportTransport func(*http.Request) (*http.Response, error)

func (f reportTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func reportResponse(code int, data string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(data)), Header: make(http.Header)}
}

func reportTestImage(t *testing.T) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 40, 30))); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func reportPuzzle(data []byte) string {
	img := "data:image/png;base64," + base64.StdEncoding.EncodeToString(data)
	return fmt.Sprintf(`{"id":"test","sample":%q,"grid":%q,"rows":3,"columns":4,"expires_in":120}`, img, img)
}

func TestReportFormRequest(t *testing.T) {
	img := reportTestImage(t)
	peer := domaintest.ID("reported")
	transport := reportTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method != "POST" || req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" {
			t.Fatal("unexpected method or private headers")
		}
		switch req.URL.String() {
		case "https://corsa.chat/api/feedback/captcha":
			if req.Body != http.NoBody {
				t.Fatal("challenge request must not contain any data")
			}
			return reportResponse(201, reportPuzzle(img)), nil
		case "https://corsa.chat/api/feedback":
			if err := req.ParseMultipartForm(6 << 20); err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"theme": "other", "description": "[report] Corsa ID " + peer.String() + ".\n\nspam",
				"email": "test@example.org", "captcha_id": "test", "captcha_answer": "0,3,7"}
			if len(req.MultipartForm.Value) != len(want) || len(req.MultipartForm.File) != 1 {
				t.Fatal("unexpected data in report")
			}
			for k, v := range want {
				if req.FormValue(k) != v {
					t.Errorf("%s = %q", k, req.FormValue(k))
				}
			}
			file, header, err := req.FormFile("file")
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(file)
			_ = file.Close()
			if err != nil || !bytes.Equal(got, img) || header.Filename != "screenshot.png" || header.Header.Get("Content-Type") != "image/png" {
				t.Fatal("incorrect screenshot")
			}
			return reportResponse(201, `{"id":0}`), nil
		default:
			t.Fatalf("unexpected destination %s", req.URL)
			return nil, nil
		}
	})
	ch := postReport(t.Context(), transport, nil).challenge
	if ch == nil || ch.id != "test" || ch.expires.Before(time.Now()) {
		t.Fatal("challenge rejected")
	}
	s := reportSubmission{peer: peer, reason: "spam", email: "test@example.org", attachment: readReportImage(bytes.NewReader(img)),
		captchaID: ch.id, answer: reportTiles{0: true, 3: true, 7: true}.answer()}
	if !postReport(t.Context(), transport, &s).sent {
		t.Fatal("missing confirmation")
	}
}

func TestReportFormFailures(t *testing.T) {
	s := reportSubmission{peer: domaintest.ID("peer"), reason: "spam", captchaID: "test", answer: "0"}
	for _, tc := range []struct {
		code         int
		data, status string
	}{
		{201, "{}", "report.failed"}, {201, `{"id":null}`, "report.failed"}, {201, `{"id":3}`, "report.failed"},
		{422, `{"code":"captcha_wrong"}`, "report.retryCaptcha"}, {422, `{"code":"captcha_expired"}`, "report.retryCaptcha"},
		{429, "", "report.rate"}, {413, "", "report.imageError"}, {503, "", "report.failed"}, {307, "", "report.failed"},
	} {
		calls := 0
		result := postReport(t.Context(), reportTransport(func(req *http.Request) (*http.Response, error) {
			calls++
			resp := reportResponse(tc.code, tc.data)
			resp.Header.Set("Location", "https://example.invalid/")
			return resp, nil
		}), &s)
		if calls != 1 || result.sent || result.status != tc.status {
			t.Errorf("%d: %+v, requests %d", tc.code, result, calls)
		}
	}
	if readReportImage(strings.NewReader("text")) != nil || readReportImage(bytes.NewReader(make([]byte, reportImageLimit+1))) != nil {
		t.Fatal("invalid image accepted")
	}
	s.reason = strings.Repeat("a", reportReasonLimit-1) + "😀"
	if s.validDraft() {
		t.Fatal("UTF-16 length limit ignored")
	}
	s.reason = ""
	s.attachment = readReportImage(bytes.NewReader(reportTestImage(t)))
	for _, reason := range []string{"", "  \t\n", "a b", "а　б"} {
		s.reason = reason
		if s.validDraft() {
			t.Fatal("screenshot allowed a missing or incomplete description")
		}
	}
	s.reason = "абв"
	if !s.validDraft() {
		t.Fatal("three non-space characters should suffice")
	}
	s.email = "invalid"
	if s.validDraft() {
		t.Fatal("invalid reply address accepted")
	}
	offline := reportTransport(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})
	if got := postReport(t.Context(), offline, nil); got.challenge != nil || got.status != "report.failed" {
		t.Fatalf("unexpected offline result: %+v", got)
	}
}

func TestReportFormTouch(t *testing.T) {
	for _, lang := range supportedLanguages {
		t.Run(lang.Code, func(t *testing.T) {
			w := newBlockedChatTestWindow(t)
			w.language = lang.Code
			w.contextMenuPeer = domaintest.ID("report")
			f := w.newReportForm()
			d := &reportConfirmation{peer: w.contextMenuPeer, form: f, list: layout.List{Axis: layout.Vertical}}
			w.reportConfirm = d
			d.focus.open(nil)
			puzzle := reportPuzzle(reportTestImage(t))
			requests := make(chan string, 5)
			f.transport = reportTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/api/feedback/captcha" {
					requests <- "captcha"
					return reportResponse(201, puzzle), nil
				}
				requests <- req.FormValue("captcha_answer")
				return reportResponse(201, `{"id":0}`), nil
			})
			var router input.Router
			frame := func() {
				gtx := layout.Context{Now: time.Now(), Ops: new(op.Ops), Source: router.Source(), Locale: textLocale(lang.Code),
					Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Exact(image.Pt(360, 680))}
				w.handleReportForm(gtx, d)
				if w.reportConfirm != nil {
					w.layoutReportForm(gtx, d)
				}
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
				t.Fatalf("no control %q", label)
			}
			wait := func(want string) {
				t.Helper()
				select {
				case got := <-requests:
					if got != want {
						t.Fatalf("request %q, want %q", got, want)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("no request")
				}
				w.sendWG.Wait()
				frame()
			}
			frame()
			if !router.Source().Focused(&f.reason) {
				t.Fatal("description did not receive initial focus")
			}
			tap(w.t("report.next"))
			if f.status != "" || f.pending != nil || f.canAdvance() {
				t.Fatal("empty report should leave Next disabled")
			}
			router.Queue(key.EditEvent{Text: "sp"})
			frame()
			if f.reason.Text() != "sp" || f.canAdvance() {
				t.Fatal("first keystrokes did not reach the description or Next enabled too early")
			}
			router.Queue(key.EditEvent{Range: key.Range{Start: 2, End: 2}, Text: "am"})
			frame()
			if !f.canAdvance() {
				t.Fatal("Next stayed disabled after typing a description")
			}
			router.Queue(key.EditEvent{Range: key.Range{Start: 0, End: 4}, Text: "   "})
			frame()
			tap(w.t("report.next"))
			if f.canAdvance() || f.pending != nil || f.status != "" {
				t.Fatal("Next did not disable after clearing the description")
			}
			f.reason.SetText("spam")
			frame()
			tap(w.t("report.next"))
			wait("captcha")
			if !f.block || w.client.UserBlocks().Contains(d.peer) {
				t.Fatal("block should be selected but not applied before confirmation")
			}
			tap(w.t("report.block"))
			if f.block {
				t.Fatal("cannot deselect the block option")
			}
			tap(w.t("report.tile", 1))
			tap(w.t("report.tile", 12))
			if f.selected.answer() != "0,11" || len(requests) != 0 {
				t.Fatal("unexpected tile order or premature submission")
			}
			tap(w.t("chat.back"))
			if f.verifying || f.reason.Text() != "spam" || f.challenge != nil || f.block {
				t.Fatal("back lost draft or retained puzzle")
			}
			tap(w.t("report.next"))
			wait("captcha")
			tap(w.t("terms.send"))
			if f.pending != nil || f.challenge == nil || len(requests) != 0 {
				t.Fatal("empty selection submitted")
			}
			tap(w.t("report.tile", 2))
			f.challenge.expires = time.Now().Add(-time.Second)
			tap(w.t("terms.send"))
			if f.status != "report.retryCaptcha" || f.selected.answer() != "" || len(requests) != 0 {
				t.Fatal("expired challenge was not discarded")
			}
			tap(w.t("report.refresh"))
			wait("captcha")
			if f.block || w.client.UserBlocks().Contains(d.peer) {
				t.Fatal("refresh changed blocking preference")
			}
			tap(w.t("report.block"))
			tap(w.t("report.tile", 5))
			tap(w.t("terms.send"))
			wait("4")
			if !f.sent || f.reason.Text() != "" || len(requests) != 0 {
				t.Fatal("unexpected submission state")
			}
			if f.status != "report.sentBlocked" || !w.client.UserBlocks().Contains(d.peer) || w.client.UserBlocks().Contains(w.snap.ActivePeer) {
				t.Fatal("incorrect contact block after success")
			}
			d.cancel.Click()
			frame()
			if w.reportConfirm != nil {
				t.Fatal("success dialog still open")
			}
		})
	}
}

func TestReportFormBlockRequiresConsentAndReceipt(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	w.contextMenuPeer = w.snap.ActivePeer
	peer := w.contextMenuPeer
	testResult := func(block, sent bool) *reportForm {
		f := w.newReportForm()
		if !block {
			f.block = false
		}
		ch := make(chan reportResult, 1)
		ch <- reportResult{sent: sent}
		f.pending = ch
		w.pollReport(&reportConfirmation{peer: peer, form: f})
		return f
	}
	list := w.client.UserBlocks()
	if f := testResult(true, false); f.sent || list.Contains(peer) {
		t.Fatal("failed report blocked the contact")
	}
	if f := testResult(false, true); f.status != "report.sent" || list.Contains(peer) {
		t.Fatal("report blocked the contact despite opting out")
	}
	if !w.setUserBlocked(peer, true) {
		t.Fatal("could not prepare blocked contact")
	}
	if f := testResult(true, true); f.offerBlock || f.block || !list.Contains(peer) {
		t.Fatal("report offered or changed an existing block")
	}
}

func TestReportFormCancelledRequest(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	d := &reportConfirmation{form: w.newReportForm()}
	w.reportConfirm = d
	started := make(chan context.Context, 1)
	d.form.transport = reportTransport(func(req *http.Request) (*http.Response, error) {
		started <- req.Context()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	w.startReportRequest(d, nil)
	var ctx context.Context
	select {
	case ctx = <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request did not start")
	}
	w.closePeerMenu()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("closing the menu did not stop the request")
	}
	w.sendWG.Wait()
	if d.form.pending != nil || w.reportConfirm != nil {
		t.Fatal("abandoned request remained attached")
	}
}
