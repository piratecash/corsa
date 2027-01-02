//go:build !android

package desktop

import (
	"context"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
)

func (*Window) platformClipboardFile() (string, error) {
	const uriList = "text/uri-list"
	// Gio only requests plain text. Ask a desktop helper for the explicit
	// URI offer, with one short deadline for both probes. Missing helpers
	// and absent formats leave the ordinary Gio text path available.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	var types, read *exec.Cmd
	if os.Getenv("WAYLAND_DISPLAY") != "" {
		types = exec.CommandContext(ctx, "wl-paste", "--list-types")
		read = exec.CommandContext(ctx, "wl-paste", "--no-newline", "--type", uriList)
	} else if os.Getenv("DISPLAY") != "" {
		types = exec.CommandContext(ctx, "xclip", "-selection", "clipboard", "-out", "-target", "TARGETS")
		read = exec.CommandContext(ctx, "xclip", "-selection", "clipboard", "-out", "-target", uriList)
	} else {
		return "", nil
	}
	offers, err := clipboardOutput(types)
	if err != nil || !slices.Contains(strings.Fields(offers), uriList) {
		return "", nil
	}
	data, err := clipboardOutput(read)
	if err != nil {
		return "", errClipboardFile
	}
	return clipboardFileFromURIList(data)
}

func clipboardOutput(cmd *exec.Cmd) (string, error) {
	const limit = 64 << 10
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	data, err := io.ReadAll(io.LimitReader(out, limit+1))
	_ = out.Close()
	if waitErr := cmd.Wait(); waitErr != nil || err != nil || len(data) > limit {
		return "", errClipboardFile
	}
	return string(data), nil
}
