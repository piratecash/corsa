//go:build windows

package secretfile

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"golang.org/x/sys/windows"
)

const durablePublishedFileSync durableStep = "published_file_sync"

// The read-only os.Root handle cannot be used for FlushFileBuffers.
func (d *Dir) syncDurableDirectory() (err error) {
	handle, err := d.reopenDirectory(windows.GENERIC_WRITE | windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return fmt.Errorf("open directory for flush: %w", err)
	}
	defer func() { err = errors.Join(err, windows.CloseHandle(handle)) }()
	if err := requireLocalNTFS(handle); err != nil {
		return err
	}
	if err := windows.FlushFileBuffers(handle); err != nil {
		return fmt.Errorf("flush directory: %w", err)
	}
	return nil
}

// MS-FSA 2.1.5.7, product note 80: a successful directory flush on other
// filesystems may do nothing. SMB can also report NTFS. Require a local
// volume GUID on this very handle. Never use the returned path for I/O.
func requireLocalNTFS(handle windows.Handle) error {
	var filesystem [32]uint16
	var flags uint32
	if err := windows.GetVolumeInformationByHandle(handle, nil, 0, nil, nil, &flags, &filesystem[0], uint32(len(filesystem))); err != nil {
		return fmt.Errorf("query storage volume: %w", err)
	}
	if windows.UTF16ToString(filesystem[:]) != "NTFS" || flags&windows.FILE_PERSISTENT_ACLS == 0 {
		return fmt.Errorf("%w: local NTFS with persistent ACLs required", ErrDurabilityUnsupported)
	}
	const volumeNameGUID = 1
	path := make([]uint16, 512)
	for {
		n, err := windows.GetFinalPathNameByHandle(handle, &path[0], uint32(len(path)), volumeNameGUID)
		if err != nil {
			return fmt.Errorf("resolve local volume GUID: %w", err)
		}
		if n < uint32(len(path)) {
			break
		}
		path = make([]uint16, n+1)
	}
	if !strings.HasPrefix(windows.UTF16ToString(path), `\\?\Volume{`) {
		return fmt.Errorf("%w: local NTFS volume required", ErrDurabilityUnsupported)
	}
	return nil
}

// Flush the published file as well as its parent. Only the exact file
// that replaced the target can confirm this write.
func (d *Dir) publishDurable(temporary, name string) (DurableCommit, error) {
	before, err := d.Lstat(temporary)
	if err != nil {
		return DurableNotCommitted, err
	}
	if err := d.root.Rename(temporary, name); err != nil {
		return DurableNotCommitted, stripPath(err)
	}
	file, err := d.openRegular(name, windows.FILE_GENERIC_WRITE|windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return DurableIndeterminate, err
	}
	after, err := file.Stat()
	if err == nil && !os.SameFile(before, after) {
		err = errSecretChanged
	}
	if err == nil {
		err = d.durableFailure(durablePublishedFileSync)
	}
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(stripPath(err), stripPath(file.Close())); err != nil {
		return DurableIndeterminate, err
	}
	return d.confirmDurableParent()
}

func (d *Dir) openRegularForRead(name string) (*os.File, error) {
	return d.openRegular(name, windows.FILE_GENERIC_READ)
}

// FILE_OPEN_REPARSE_POINT opens the link itself. Reject every reparse
// point by its opened handle before reading or flushing any bytes.
func (d *Dir) openRegular(name string, access uint32) (*os.File, error) {
	if err := checkSingleName(name); err != nil {
		return nil, err
	}
	component, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return nil, err
	}
	handle, err := d.openRelative(component, access, windows.FILE_NON_DIRECTORY_FILE|windows.FILE_OPEN_REPARSE_POINT)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(handle), "pinned-secret")
	info, err := file.Stat()
	if err == nil && (!info.Mode().IsRegular() || fileAttributes(info)&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0) {
		err = fs.ErrInvalid
	}
	if err != nil {
		return nil, errors.Join(stripPath(err), stripPath(file.Close()))
	}
	return file, nil
}
