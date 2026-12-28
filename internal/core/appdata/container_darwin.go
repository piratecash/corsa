//go:build !ios && cgo

package appdata

/*
#cgo LDFLAGS: -framework Foundation -framework Security
#include <stdlib.h>
const char *corsaContainer(const char *teamID, char **groupPath, char **libraryPath);
*/
import "C"

import (
	"errors"
	"unsafe"
)

func containerPaths(team string) (string, string, error) {
	id := C.CString(team)
	defer C.free(unsafe.Pointer(id))
	var group, library *C.char
	err := C.corsaContainer(id, &group, &library)
	defer C.free(unsafe.Pointer(group))
	defer C.free(unsafe.Pointer(library))
	if err != nil {
		return "", "", errors.New(C.GoString(err))
	}
	return C.GoString(group), C.GoString(library), nil
}
