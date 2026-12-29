#import <UIKit/UIKit.h>
#include <stdatomic.h>

// Public view controller from gioui.org/app/framework_ios.h in libCorsa.a.
@interface GioViewController : UIViewController
@end

// Keep Gio's Metal surface at the window size. Resizing the drawable inside
// UIKit's keyboard animation stretches the old frame across the new bounds.
// Gio reads a single snapshot per frame: points covered, -1 hiding, 0 hidden.
static atomic_int keyboardState;
int corsaKeyboardState(void) {
    return atomic_load(&keyboardState);
}

@interface CorsaViewController : GioViewController
@end

@implementation CorsaViewController
- (void)loadView {
    [super loadView];
    NSNotificationCenter *center = NSNotificationCenter.defaultCenter;
    // Replace only Gio's keyboard resizing. Keep its lifecycle observers.
    for (NSNotificationName name in @[UIKeyboardWillShowNotification,
                                      UIKeyboardWillChangeFrameNotification,
                                      UIKeyboardWillHideNotification]) {
        [center removeObserver:self name:name object:nil];
        [center addObserver:self selector:@selector(corsaKeyboardChanged:) name:name object:nil];
    }
    [center addObserver:self selector:@selector(corsaKeyboardChanged:) name:UIKeyboardDidHideNotification object:nil];
    [center addObserver:self selector:@selector(corsaKeyboardChanged:) name:UIApplicationDidEnterBackgroundNotification object:nil];
}

- (void)corsaKeyboardChanged:(NSNotification *)note {
    UIView *view = self.view;
    if (!view.window) return;
    int next = 0;
    if ([note.name isEqualToString:UIKeyboardWillHideNotification]) {
        next = -1;
    } else if ([note.name isEqualToString:UIKeyboardWillShowNotification] ||
               [note.name isEqualToString:UIKeyboardWillChangeFrameNotification]) {
        CGRect end = [note.userInfo[UIKeyboardFrameEndUserInfoKey] CGRectValue];
        CGRect local = [view convertRect:end fromCoordinateSpace:view.window.windowScene.screen.coordinateSpace];
        CGRect overlap = CGRectIntersection(view.bounds, local);
        if (!CGRectIsEmpty(overlap) && CGRectGetMaxY(overlap) >= CGRectGetMaxY(view.bounds)) {
            next = (int)ceil(CGRectGetHeight(overlap));
        } else if (corsaKeyboardState() != 0) {
            next = -1;
        }
    }
    if (atomic_exchange(&keyboardState, next) != next) {
        [view setNeedsLayout];
    }
}
@end

@interface CorsaDelegate : UIResponder <UIApplicationDelegate>
@end
@implementation CorsaDelegate
@end

@interface CorsaScene : UIResponder <UIWindowSceneDelegate>
@property(nonatomic, strong) UIWindow *window;
@property(nonatomic, strong) NSMutableArray<NSURL *> *pendingLinks;
- (void)showStartupResult;
@end

// Corsa has one scene and one embedded Gio runtime. GioViewController.loadView
// waits synchronously for a Go window, so don't attach it during database and
// identity setup. Keep the result across scene reconnections.
extern void gio_runMain(void);
extern void gio_onOpenURI(CFTypeRef);
static __weak CorsaScene *activeScene;
static BOOL startupFinished;
static NSString *startupFailure;

void corsaStartupFinished(const char *failure) {
    @autoreleasepool {
        NSString *code = failure ? [NSString stringWithUTF8String:failure] : nil;
        dispatch_async(dispatch_get_main_queue(), ^{
            startupFailure = code;
            startupFinished = YES;
            [activeScene showStartupResult];
        });
    }
}

@implementation CorsaScene
- (void)scene:(UIScene *)scene willConnectToSession:(UISceneSession *)session
      options:(UISceneConnectionOptions *)options {
    activeScene = self;
    self.pendingLinks = [NSMutableArray array];
    self.window = [[UIWindow alloc] initWithWindowScene:(UIWindowScene *)scene];
    [self showStartupResult];
    [self.window makeKeyAndVisible];
    [self scene:scene openURLContexts:options.URLContexts];
    if (!startupFinished) {
        // Same one-shot entry point that Gio calls when its view loads.
        gio_runMain();
    }
}

- (void)showStartupResult {
    if (startupFinished && !startupFailure) {
        self.window.rootViewController = [[CorsaViewController alloc] init];
        for (NSURL *url in self.pendingLinks) {
            gio_onOpenURI((__bridge CFTypeRef)url.absoluteString);
        }
        [self.pendingLinks removeAllObjects];
        return;
    }

    UIViewController *screen = [[UIViewController alloc] init];
    screen.view.backgroundColor = UIColor.systemBackgroundColor;
    UILabel *label = [[UILabel alloc] init];
    label.numberOfLines = 0;
    label.textAlignment = NSTextAlignmentCenter;
    label.font = [UIFont preferredFontForTextStyle:UIFontTextStyleBody];
    label.adjustsFontForContentSizeCategory = YES;
    label.text = startupFailure
        ? [NSString stringWithFormat:@"Corsa could not start.\n\nKeep the app installed to preserve your profile. Contact i@p.cash with this code:\n\n%@", startupFailure]
        : @"Starting Corsa…";
    label.translatesAutoresizingMaskIntoConstraints = NO;
    [screen.view addSubview:label];
    UILayoutGuide *safe = screen.view.safeAreaLayoutGuide;
    [NSLayoutConstraint activateConstraints:@[
        [label.centerYAnchor constraintEqualToAnchor:safe.centerYAnchor],
        [label.leadingAnchor constraintEqualToAnchor:safe.leadingAnchor constant:24],
        [label.trailingAnchor constraintEqualToAnchor:safe.trailingAnchor constant:-24],
    ]];
    self.window.rootViewController = screen;
}

- (void)scene:(UIScene *)scene openURLContexts:(NSSet<UIOpenURLContext *> *)contexts {
    if (startupFailure) return;
    for (UIOpenURLContext *context in contexts) {
        if (startupFinished) {
            gio_onOpenURI((__bridge CFTypeRef)context.URL.absoluteString);
        } else {
            [self.pendingLinks addObject:context.URL];
        }
    }
}
@end

int main(int argc, char **argv) {
    @autoreleasepool {
        return UIApplicationMain(argc, argv, nil, NSStringFromClass(CorsaDelegate.class));
    }
}
