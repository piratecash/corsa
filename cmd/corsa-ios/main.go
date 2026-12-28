//go:build ios

// Command corsa-ios runs as a static library hosted by GioViewController.
package main

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#import <Foundation/Foundation.h>
#include <stdlib.h>

extern void corsaStartupFinished(const char *failure);

// Fail closed before the first profile write. The directory is persistent,
// but must never migrate to another device through an automatic backup.
static char *profilePath(void) {
    @autoreleasepool {
        NSFileManager *fm = NSFileManager.defaultManager;
        NSURL *base = [fm URLForDirectory:NSApplicationSupportDirectory inDomain:NSUserDomainMask
                       appropriateForURL:nil create:YES error:nil];
        NSURL *dir = [base URLByAppendingPathComponent:@"Corsa" isDirectory:YES];
        if (!dir) return NULL;
        NSDictionary *attrs = @{NSFilePosixPermissions: @0700,
                                NSFileProtectionKey: NSFileProtectionCompleteUntilFirstUserAuthentication};
        if (![fm createDirectoryAtURL:dir withIntermediateDirectories:YES attributes:attrs error:nil] ||
            ![fm setAttributes:attrs ofItemAtPath:dir.path error:nil] ||
            ![dir setResourceValue:@YES forKey:NSURLIsExcludedFromBackupKey error:nil]) return NULL;
        return strdup(dir.fileSystemRepresentation);
    }
}
*/
import "C"

import (
	"errors"
	"io/fs"
	"strconv"
	"syscall"
	"unsafe"

	"github.com/piratecash/corsa/internal/app/desktop"
	"github.com/piratecash/corsa/internal/core/appdata"
	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/secretfile"
)

// Only fixed labels and numeric system errors cross into the user interface.
// Startup errors may contain private paths, identifiers or other profile data.
func startupFailure(stage string, err error) {
	code := stage
	var location *secretfile.UnsafeLocationError
	var errno syscall.Errno
	switch {
	case errors.As(err, &location):
		code += "-" + string(location.Violation) + "-" + strconv.Itoa(location.Component.LevelsAbove)
	case errors.Is(err, secretfile.ErrUnsafeLocation):
		code += "-container"
	case errors.As(err, &errno):
		code += "-errno-" + strconv.Itoa(int(errno))
	case errors.Is(err, fs.ErrPermission):
		code += "-permission"
	}
	c := C.CString(code)
	defer C.free(unsafe.Pointer(c))
	C.corsaStartupFinished(c)
}

func main() {
	path := C.profilePath()
	if path == nil {
		startupFailure("storage", nil)
		return
	}
	appdata.SetDir(C.GoString(path))
	C.free(unsafe.Pointer(path))
	crashlog.Setup()
	defer crashlog.DeferRecover()
	var stage string
	if err := desktop.RunWithStartup(func(current string) {
		stage = current
		if stage == "ready" {
			C.corsaStartupFinished(nil)
		}
	}); err != nil {
		startupFailure(stage, err)
	}
}
