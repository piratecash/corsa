//go:build darwin && !ios && cgo

// Standalone probe. Never start a node, load a user identity or open a real profile.
package main

/*
#cgo LDFLAGS: -framework Foundation -framework Security
#include <stdlib.h>
const char *resolveContainer(char **directory, char **logs);
*/
import "C"

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"unsafe"

	"github.com/piratecash/corsa/internal/core/appdata"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) != 2 || (os.Args[1] != "init" && os.Args[1] != "verify") {
		return errors.New("expected init or verify")
	}
	var root, logs *C.char
	err := C.resolveContainer(&root, &logs)
	defer C.free(unsafe.Pointer(root))
	defer C.free(unsafe.Pointer(logs))
	if err != nil {
		return errors.New(C.GoString(err))
	}
	return probe(C.GoString(root), C.GoString(logs), os.Args[1] == "init")
}

func probe(container, logs string, initialize bool) error {
	if !filepath.IsAbs(container) || (logs != "" && !filepath.IsAbs(logs)) {
		return errors.New("invalid container or log directory")
	}
	dir := filepath.Join(container, "CorsaProbe")
	marker := filepath.Join(dir, "marker")
	dbPath := filepath.Join(dir, "state.db")
	var owner domain.PeerIdentity
	if initialize {
		// Exclusive creation prevents an update test from resetting its own fixture.
		if err := os.Mkdir(dir, 0o700); err != nil {
			return err
		}
		rand.Read(owner[:])
		if err := os.WriteFile(marker, []byte(owner.String()), 0o600); err != nil {
			return err
		}
	} else {
		// storage.Open can create a database. Refuse missing/empty fixtures first.
		for _, path := range []string{dir, marker, dbPath} {
			info, err := os.Lstat(path)
			if err != nil {
				return err
			}
			if path == dir && !info.IsDir() || path != dir && (!info.Mode().IsRegular() || info.Size() == 0) {
				return fmt.Errorf("invalid fixture %s", path)
			}
		}
		raw, err := os.ReadFile(marker)
		if err != nil {
			return err
		}
		owner, err = domain.ParsePeerIdentity(string(raw))
		if err != nil {
			return err
		}
	}

	appdata.SetDir(dir)
	defer appdata.SetDir("")
	db, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: filepath.Join(appdata.DefaultDir(), "state.db"),
		Owner:        owner, Catalog: migrations.Catalog(),
	})
	if err != nil {
		return err
	}
	if err := db.Close(); err != nil {
		return err
	}
	if !initialize && db.OpenedAtVersion() == 0 {
		return errors.New("expected an existing Corsa database")
	}
	if logs != "" {
		if err := writeDiagnostic(logs); err != nil {
			return err
		}
	}
	fmt.Printf("OK container=%s fixture=%s schema=%v\n", dir, owner.String(), db.SchemaVersion())
	return nil
}

// Publish only a constant event. Never redirect zerolog, stderr or panic dumps here.
func writeDiagnostic(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".probe-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.WriteString("storage check passed\n")
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, "corsa.log"))
}
