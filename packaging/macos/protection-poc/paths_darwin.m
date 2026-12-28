//go:build darwin && !ios && cgo

#import <Foundation/Foundation.h>
#import <Security/Security.h>
#include <string.h>

// The app chooses no paths from arguments, environment overrides or user defaults.
// Require the expected signed entitlements BEFORE asking for a container.
const char *resolveContainer(char **directory, char **logs) {
    @autoreleasepool {
        SecCodeRef code = NULL;
        CFDictionaryRef info = NULL;
        if (SecCodeCopySelf(kSecCSDefaultFlags, &code) != errSecSuccess)
            return "cannot identify executable";
        OSStatus status = SecCodeCopySigningInformation(code, kSecCSSigningInformation, &info);
        CFRelease(code);
        if (status != errSecSuccess)
            return "cannot read signature";
        NSDictionary *signing = [(NSDictionary *)info autorelease];
        NSDictionary *rights = signing[(NSString *)kSecCodeInfoEntitlementsDict];
        NSString *identifier = NSBundle.mainBundle.bundleIdentifier;
        NSFileManager *fm = NSFileManager.defaultManager;
        NSURL *root = nil;
        NSURL *publicLogs = nil;
        if ([identifier isEqualToString:@"chat.corsa.probe.sandbox"]) {
            if (@available(macOS 14, *)) {
                if (![rights[@"com.apple.security.app-sandbox"] isEqual:@YES])
                    return "missing App Sandbox entitlement";
                root = [fm URLForDirectory:NSApplicationSupportDirectory inDomain:NSUserDomainMask
                         appropriateForURL:nil create:NO error:nil];
                // Never accept the ordinary Application Support directory in the control run.
                if (![root.path hasSuffix:@"/Containers/chat.corsa.probe.sandbox/Data/Library/Application Support"])
                    return "no isolated sandbox directory";
            } else {
                return "app container protection requires macOS 14+";
            }
        } else if ([identifier isEqualToString:@"chat.corsa.probe.group"]) {
            if (@available(macOS 15, *)) {
                NSString *team = signing[(NSString *)kSecCodeInfoTeamIdentifier];
                if (!team.length)
                    return "group probe needs a Team ID, ad-hoc signing is insufficient";
                NSString *group = [team stringByAppendingString:@".chat.corsa.probe"];
                NSArray *groups = rights[@"com.apple.security.application-groups"];
                if (![groups isEqual:@[group]])
                    return "incorrect App Groups entitlement";
                root = [fm containerURLForSecurityApplicationGroupIdentifier:group];
                NSURL *library = [fm URLForDirectory:NSLibraryDirectory inDomain:NSUserDomainMask
                                    appropriateForURL:nil create:NO error:nil];
                publicLogs = [library URLByAppendingPathComponent:@"Logs/CorsaProtectionPoC" isDirectory:YES];
                if (!publicLogs.isFileURL)
                    return "no diagnostic directory";
            } else {
                return "group container protection requires macOS 15+";
            }
        } else {
            return "run the packaged PoC app";
        }
        if (!root.isFileURL)
            return "no container URL";
        *directory = strdup(root.fileSystemRepresentation);
        if (publicLogs)
            *logs = strdup(publicLogs.fileSystemRepresentation);
        if (!*directory || (publicLogs && !*logs))
            return "cannot copy paths";
        return NULL;
    }
}
