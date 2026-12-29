package desktop

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#import <UIKit/UIKit.h>
#include <stdlib.h>
extern int corsaKeyboardState(void);

static void openLink(const char *raw) {
    NSURL *url = [NSURL URLWithString:[NSString stringWithUTF8String:raw]];
    if (![url.scheme.lowercaseString isEqualToString:@"https"] &&
        ![url.scheme.lowercaseString isEqualToString:@"http"]) return;
    dispatch_async(dispatch_get_main_queue(), ^{
        [UIApplication.sharedApplication openURL:url options:@{} completionHandler:nil];
    });
}
*/
import "C"

import "unsafe"

const isAndroid = false

var platformBackgroundNetwork func(enabled bool, channel, status string)

func init() {
	iosKeyboardState = func() int { return int(C.corsaKeyboardState()) }
}

func openBrowser(url string) {
	raw := C.CString(url)
	defer C.free(unsafe.Pointer(raw))
	C.openLink(raw)
}

// The mobile UI exports files through the system document picker.
func exportFileName(name string) string { return name }
func openFile(string)                   {}
func revealFileInDir(string)            {}
