package secretfile

import "golang.org/x/sys/unix"

// Keep first-use identity creation inside the pinned directory without
// requiring permission to create hard links in the iOS app container.
// RENAME_EXCL preserves WriteNew's no-overwrite guarantee even in a race.
func (d *Dir) publishNew(tmp, name string) error {
	directory, err := d.root.Open(".")
	if err != nil {
		return err
	}
	defer directory.Close()
	fd := int(directory.Fd())
	return unix.RenameatxNp(fd, tmp, fd, name, unix.RENAME_EXCL)
}
