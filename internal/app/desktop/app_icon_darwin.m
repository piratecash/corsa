//go:build !ios

#import <AppKit/AppKit.h>
#import <dispatch/dispatch.h>
#import <UserNotifications/UserNotifications.h>

#include <stddef.h>

void corsaSetApplicationIcon(const unsigned char *data, size_t length) {
	if (data == NULL || length == 0) {
		return;
	}

	@autoreleasepool {
		NSData *iconData = [NSData dataWithBytes:data length:length];
		NSImage *icon = [[NSImage alloc] initWithData:iconData];
		if (icon == nil) {
			return;
		}

		dispatch_async(dispatch_get_main_queue(), ^{
			[NSApp setApplicationIconImage:icon];
			[icon release];
		});
	}
}

// Main queue only. Permission may arrive after further messages or a clear.
static long long dockUnread;
static void displayDockBadge(void) {
    NSApp.dockTile.badgeLabel = dockUnread > 0 ? [NSString stringWithFormat:@"%lld", dockUnread] : nil;
}

void corsaSetDockBadge(long long count) {
    dispatch_async(dispatch_get_main_queue(), ^{
        dockUnread = count;
        displayDockBadge();
        // UNUserNotificationCenter requires an application bundle. The raw
        // development executable can still use the AppKit tile directly.
        if (count > 0 && [NSBundle.mainBundle.bundleURL.pathExtension isEqualToString:@"app"]) {
            if (@available(macOS 10.14, *)) {
                static dispatch_once_t once;
                dispatch_once(&once, ^{
                    [UNUserNotificationCenter.currentNotificationCenter requestAuthorizationWithOptions:UNAuthorizationOptionBadge
                        completionHandler:^(BOOL granted, NSError *error) {
                            if (granted) {
                                dispatch_async(dispatch_get_main_queue(), ^{ displayDockBadge(); });
                            }
                        }];
                });
            }
        }
    });
}
