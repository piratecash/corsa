//go:build !ios

#import <AppKit/AppKit.h>
#include <string.h>

// Use the explicit file type only. Finder can also put a display name on
// the pasteboard, and a copied string that looks like a path is still text.
static int corsaPasteboardFile(NSPasteboard *board, char **result) {
    NSArray<NSPasteboardItem *> *items = board.pasteboardItems;
    for (NSPasteboardItem *item in items) {
        if (![item.types containsObject:NSPasteboardTypeFileURL]) {
            continue;
        }
        if (items.count != 1) {
            return -1;
        }
        NSString *url = [item stringForType:NSPasteboardTypeFileURL];
        const char *value = url.UTF8String;
        if (!value || !*value) {
            return -1;
        }
        *result = strdup(value);
        return *result ? 1 : -1;
    }
    return 0;
}

int corsaClipboardFile(char **result) {
    @autoreleasepool {
        return corsaPasteboardFile(NSPasteboard.generalPasteboard, result);
    }
}
