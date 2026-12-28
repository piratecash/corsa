//go:build !darwin || ios

package crashlog

import "github.com/rs/zerolog"

func withDiagnostic(logger zerolog.Logger, _ string) (zerolog.Logger, func()) {
	return logger, func() {}
}
