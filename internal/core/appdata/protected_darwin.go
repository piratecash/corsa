//go:build !ios

package appdata

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func anchorProtected() error {
	// Overrides can put keys, logs or SQLite sidecars back outside the group.
	// Keep custom encrypted-volume profiles in the existing distribution.
	for _, key := range []string{
		DataDirEnv, "CORSA_CHATLOG_DIR", "CORSA_STATE_DB_PATH", "CORSA_IDENTITY_PATH",
		"CORSA_TRUST_STORE_PATH", "CORSA_IDENTITY_INTENTS_PATH", "CORSA_PEERS_PATH",
		"CORSA_SECURE_SESSION_STORE_PATH", "CORSA_DOWNLOAD_DIR",
	} {
		if os.Getenv(key) != "" {
			return fmt.Errorf("%s is set: use the custom-directory build or remove this override before migration", key)
		}
	}
	// The listen port is also used in identity and database filenames.
	if strings.Contains(os.Getenv("CORSA_LISTEN_ADDRESS"), "/") {
		return errors.New("invalid CORSA_LISTEN_ADDRESS for protected storage")
	}
	group, library, err := containerPaths(macTeamID)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(group) || !filepath.IsAbs(library) {
		return errors.New("missing absolute macOS storage paths")
	}
	legacy := filepath.Join(library, "Application Support", "CorsaCore")
	dir, err := migrateProfile(legacy, filepath.Clean(group))
	if err != nil {
		return err
	}
	SetDir(dir)
	diagnosticDir = filepath.Join(library, "Logs", "Corsa")
	return nil
}

func lockProtected(identity string) (*os.File, error) {
	if filepath.Dir(identity) != DefaultDir() {
		return nil, fmt.Errorf("%w: identity outside container", ErrProtection)
	}
	f, err := os.OpenFile(identity+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: close the other Corsa instance using this identity: %w", ErrProtection, err)
	}
	return f, nil
}

func lookup(path string) (fs.FileInfo, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return info, err
}

// migrateProfile moves the directory inode, including all WAL/SHM files and
// permissions. On APFS RENAME_SWAP exchanges unlike types atomically. Before
// the commit legacy is untouched and target is a self-link. After it legacy is
// the compatibility link and target is the complete directory. No copy, merge,
// deletion or cross-volume fallback, even when resuming an interrupted launch.
func migrateProfile(legacy, group string) (string, error) {
	fd, err := unix.Open(group, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", fmt.Errorf("open App Group: %w", err)
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return "", fmt.Errorf("lock App Group during migration: %w", err)
	}
	target := filepath.Join(group, "CorsaCore")
	old, err := lookup(legacy)
	if err != nil {
		return "", err
	}
	dest, err := lookup(target)
	if err != nil {
		return "", err
	}
	if old != nil && old.Mode()&os.ModeSymlink != 0 {
		link, err := os.Readlink(legacy)
		if err != nil || link != target {
			return "", errors.New("existing CorsaCore link has a different destination, refusing to migrate a custom profile")
		}
		if dest == nil || !dest.IsDir() {
			return "", errors.New("migrated profile is missing, restore the App Group before starting Corsa")
		}
	} else if old == nil {
		// New install or restored group with a missing compatibility link.
		if dest == nil {
			if err := os.Mkdir(target, 0o700); err != nil {
				return "", err
			}
		} else if !dest.IsDir() {
			return "", errors.New("invalid or interrupted App Group migration, restore the original profile")
		}
		if err := os.MkdirAll(filepath.Dir(legacy), 0o700); err != nil {
			return "", err
		}
		if err := os.Symlink(target, legacy); err != nil {
			return "", err
		}
	} else {
		if !old.IsDir() {
			return "", errors.New("legacy CorsaCore is not a directory")
		}
		if dest != nil {
			if link, err := os.Readlink(target); err != nil || link != target {
				return "", errors.New("two Corsa profiles exist, refusing to overwrite or merge them")
			}
		}
		if err := checkLegacyProfile(legacy); err != nil {
			return "", err
		}
		if dest == nil {
			if err := os.Symlink(target, target); err != nil {
				return "", err
			}
		}
		if err := unix.RenameatxNp(unix.AT_FDCWD, legacy, fd, "CorsaCore", unix.RENAME_SWAP); err != nil {
			return "", fmt.Errorf("atomic profile migration failed, original left in place: %w", err)
		}
		moved, err := os.Lstat(target)
		if err != nil || !os.SameFile(old, moved) {
			return "", errors.New("profile changed during migration, refusing startup")
		}
	}
	// URL resolution and stat alone do not prove access. Check before SetDir.
	probe, err := os.CreateTemp(target, ".access-*")
	if err != nil {
		return "", err
	}
	return target, errors.Join(probe.Close(), os.Remove(probe.Name()))
}

// Reject aliases outside the container, special files and active SQLite writers
// before changing the old layout. Ordinary Corsa files need no transformation.
func checkLegacyProfile(dir string) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		name := entry.Name()
		if info.Mode()&os.ModeSocket != 0 && strings.HasPrefix(name, "deeplink-") && strings.HasSuffix(name, ".sock") {
			return nil // the desktop handles stale delivery sockets
		}
		if !info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1 {
			return fmt.Errorf("unsupported link or special file in legacy profile: %s", path)
		}
		if !strings.HasSuffix(name, ".db") && !strings.HasSuffix(name, "-shm") {
			return nil
		}
		f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW, 0)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		lock := unix.Flock_t{Type: unix.F_WRLCK}
		if err := unix.FcntlFlock(f.Fd(), unix.F_GETLK, &lock); err != nil {
			return err
		}
		if lock.Type != unix.F_UNLCK {
			return errors.New("close all running copies of Corsa before migrating the profile")
		}
		return nil
	})
}
