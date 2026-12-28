//go:build !darwin || ios

package appdata

import "os"

func anchorProtected() error                 { return ErrProtection }
func lockProtected(string) (*os.File, error) { return nil, ErrProtection }
