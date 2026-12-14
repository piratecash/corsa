// Command releasecheck checks the build version and release notes.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

func main() {
	tag := flag.String("tag", "v"+config.CorsaVersion, "expected release tag (vX.Y.Z)")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := checkRelease("docs/release-notes", *tag); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Release version and notes verified for %s\n", *tag)
}

func checkRelease(dir, tag string) error {
	version, err := domain.ParseReleaseVersion(config.CorsaVersion)
	if err != nil {
		return err
	}
	if want := "v" + version.String(); tag != want {
		return fmt.Errorf("tag %q does not match the build version, expected %q", tag, want)
	}
	mode, err := sessionv2.ModeFor(config.ProtocolVersion, config.MinimumProtocolVersion, config.ProtocolVersionSecureSession)
	if err != nil {
		return err
	}
	if mode == sessionv2.ModeLegacyOnly {
		return fmt.Errorf("protocol version %d does not support secure sessions", config.ProtocolVersion)
	}
	path := filepath.Join(dir, "RELEASE-"+tag+".md")
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("release notes %s must be a regular file", path)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return fmt.Errorf("release notes %s are empty", path)
	}
	return nil
}
