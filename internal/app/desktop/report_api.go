package desktop

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/mail"
	"net/textproto"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"

	"github.com/piratecash/corsa/internal/core/domain"
)

// Match corsa.chat's standalone support form. The feedback service routes
// reports by the [report] prefix, not by a separate theme or authenticated API.
const (
	feedbackURL       = "https://corsa.chat/api/feedback"
	reportPrefix      = "[report] Corsa ID "
	reportReasonLimit = 480 - len(reportPrefix) - 40 - len(".\n\n")
	reportImageLimit  = 5 << 20
	reportColumns     = 4
	reportRows        = 3
)

type reportAttachment struct {
	data []byte
	ext  string
}

func readReportImage(r io.Reader) *reportAttachment {
	// Keep reads at a fixed size so Gio can reuse its Android JNI buffer.
	var buf bytes.Buffer
	n, err := io.Copy(struct{ io.Writer }{&buf}, io.LimitReader(r, reportImageLimit+1))
	if err != nil || n == 0 || n > reportImageLimit {
		return nil
	}
	data := buf.Bytes()
	// Do not transmit a local path or the user's original filename.
	var ext string
	switch http.DetectContentType(data) {
	case "image/png":
		ext = "png"
	case "image/jpeg":
		ext = "jpeg"
	default:
		if len(data) < 12 || string(data[4:8]) != "ftyp" {
			return nil
		}
		switch string(data[8:12]) {
		case "heic", "heix":
			ext = "heic"
		case "mif1", "msf1":
			ext = "heif"
		default:
			return nil
		}
	}
	return &reportAttachment{data: data, ext: ext}
}

type reportChallenge struct {
	id           string
	sample, grid image.Image
	expires      time.Time
}

type reportTiles [reportColumns * reportRows]bool

func (tiles reportTiles) answer() string {
	var indices []string
	for i, selected := range tiles {
		if selected {
			indices = append(indices, strconv.Itoa(i))
		}
	}
	return strings.Join(indices, ",")
}

type reportSubmission struct {
	peer              domain.PeerIdentity
	reason, email     string
	attachment        *reportAttachment
	captchaID, answer string
}

func (s reportSubmission) validDraft() bool {
	if s.email != "" {
		addr, err := mail.ParseAddress(s.email)
		if err != nil || addr.Address != s.email {
			return false
		}
	}
	return !s.peer.IsZero() && validReportReason(s.reason) && len(s.email) <= 255
}

func validReportReason(reason string) bool {
	count := 0
	for _, r := range reason {
		if !unicode.IsSpace(r) {
			count++
		}
	}
	return count >= 3 && reportLength(reason) <= reportReasonLimit
}

func (s reportSubmission) writeTo(m *multipart.Writer) error {
	description := reportPrefix + s.peer.String() + "."
	if s.reason != "" {
		description += "\n\n" + s.reason
	}
	fields := map[string]string{
		"theme": "other", "description": description,
		"captcha_id": s.captchaID, "captcha_answer": s.answer,
	}
	if s.email != "" {
		fields["email"] = s.email
	}
	for name, value := range fields {
		if err := m.WriteField(name, value); err != nil {
			return err
		}
	}
	if file := s.attachment; file != nil {
		part, err := m.CreatePart(textproto.MIMEHeader{
			"Content-Disposition": {fmt.Sprintf(`form-data; name="file"; filename="screenshot.%s"`, file.ext)},
			"Content-Type":        {"image/" + file.ext},
		})
		if err != nil {
			return err
		}
		if _, err := part.Write(file.data); err != nil {
			return err
		}
	}
	return m.Close()
}

type reportResult struct {
	challenge *reportChallenge
	sent      bool
	status    string // localized key; never render server text
}

// A nil submission requests a fresh puzzle with an empty body. No peer ID,
// email, chat text or attachment leaves the device until the final Send tap.
func postReport(ctx context.Context, transport http.RoundTripper, submission *reportSubmission) reportResult {
	url, timeout := feedbackURL+"/captcha", 10*time.Second
	failed := reportResult{status: "report.failed"}
	var body bytes.Buffer
	var contentType string
	if submission != nil {
		if !submission.validDraft() || submission.captchaID == "" || submission.answer == "" {
			return reportResult{status: "report.invalid"}
		}
		url, timeout = feedbackURL, 35*time.Second
		form := multipart.NewWriter(&body)
		if err := submission.writeTo(form); err != nil {
			return failed
		}
		contentType = form.FormDataContentType()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return failed
	}
	if submission != nil {
		req.Header.Set("Content-Type", contentType)
	}
	client := http.Client{Timeout: timeout, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return failed
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusTooManyRequests:
		return reportResult{status: "report.rate"}
	case http.StatusRequestEntityTooLarge:
		return reportResult{status: "report.imageError"}
	case http.StatusCreated, http.StatusUnprocessableEntity:
	default:
		return failed
	}
	const limit = 2 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit {
		return failed
	}
	if resp.StatusCode == http.StatusUnprocessableEntity {
		var problem struct{ Code string }
		if json.Unmarshal(data, &problem) == nil {
			switch problem.Code {
			case "captcha_wrong", "captcha_expired", "captcha_required":
				return reportResult{status: "report.retryCaptcha"}
			}
		}
		return reportResult{status: "report.invalid"}
	}
	if submission != nil {
		var receipt struct{ ID *int }
		if json.Unmarshal(data, &receipt) != nil || receipt.ID == nil || *receipt.ID != 0 {
			return failed
		}
		return reportResult{sent: true}
	}
	var challenge struct {
		ID, Sample, Grid string
		Columns, Rows    int
		ExpiresIn        int `json:"expires_in"`
	}
	if json.Unmarshal(data, &challenge) != nil || strings.TrimSpace(challenge.ID) == "" ||
		challenge.Columns != reportColumns || challenge.Rows != reportRows ||
		challenge.ExpiresIn < 1 || challenge.ExpiresIn > 600 {
		return failed
	}
	sample, grid := reportPNG(challenge.Sample), reportPNG(challenge.Grid)
	if sample == nil || grid == nil {
		return failed
	}
	return reportResult{challenge: &reportChallenge{
		id: challenge.ID, sample: sample, grid: grid,
		expires: time.Now().Add(time.Duration(challenge.ExpiresIn) * time.Second),
	}}
}

func reportPNG(uri string) image.Image {
	encoded, ok := strings.CutPrefix(uri, "data:image/png;base64,")
	if !ok {
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(b))
	if err != nil || cfg.Width > 1024 || cfg.Height > 1024 {
		return nil
	}
	img, err := png.Decode(bytes.NewReader(b))
	if err != nil {
		return nil
	}
	return img
}

// The web form's maxlength counts UTF-16 code units, including surrogate pairs.
func reportLength(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}
