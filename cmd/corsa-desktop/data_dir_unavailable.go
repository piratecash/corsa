package main

import (
	"errors"

	"github.com/piratecash/corsa/internal/core/appdata"
	"github.com/rs/zerolog/log"
)

// startupNoticeTitle / dataDirUnavailableHint are shown before any
// localisation is loaded — preferences live in the very directory that is
// missing — so the text is English.
const (
	startupNoticeTitle     = "Corsa cannot start"
	dataDirUnavailableHint = "The data directory is not available. If it lives in an encrypted container, mount the container and start Corsa again."
)

// reportDataDirUnavailable tells the user why the app is not starting. The
// log line reaches a terminal; a GUI launch can also show the platform notice.
func reportDataDirUnavailable(cause error) {
	log.Error().Err(cause).Msg("corsa-desktop refusing to start: data directory unavailable")
	text := dataDirUnavailableHint + "\n\n" + cause.Error()
	if errors.Is(cause, appdata.ErrProtection) {
		text = cause.Error()
	}
	if err := showStartupNotice(text); err != nil {
		log.Error().Err(err).Msg("data_dir_notice_show_failed")
	}
}
