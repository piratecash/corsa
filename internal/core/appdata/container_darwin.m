//go:build !ios && cgo

#import <Foundation/Foundation.h>
#import <Security/Security.h>
#include <string.h>

// The group is fixed by the signed build, never by argv, defaults or environment.
// On macOS even an invalid group can produce a URL. Verify membership first.
const char *corsaContainer(const char *teamID, char **groupPath, char **libraryPath) {
    @autoreleasepool {
        if (@available(macOS 15, *)) {
            SecCodeRef code = NULL;
            CFDictionaryRef info = NULL;
            if (SecCodeCopySelf(kSecCSDefaultFlags, &code) != errSecSuccess)
                return "cannot identify the running program";
            OSStatus status = SecCodeCheckValidity(code, kSecCSDefaultFlags, NULL);
            if (status == errSecSuccess)
                status = SecCodeCopySigningInformation(code, kSecCSSigningInformation, &info);
            CFRelease(code);
            if (status != errSecSuccess)
                return "invalid Corsa code signature";
            NSDictionary *signing = [(NSDictionary *)info autorelease];
            NSString *team = [NSString stringWithUTF8String:teamID];
            if (team.length != 10 || ![team isEqual:signing[(NSString *)kSecCodeInfoTeamIdentifier]])
                return "incorrect signing team for Corsa";
            NSString *identifier = signing[(NSString *)kSecCodeInfoIdentifier];
            if (![@[@"chat.corsa", @"chat.corsa.node"] containsObject:identifier])
                return "unexpected Corsa code identifier";
            NSString *group = [team stringByAppendingString:@".chat.corsa"];
            NSDictionary *rights = signing[(NSString *)kSecCodeInfoEntitlementsDict];
            if (![@[group] isEqual:rights[@"com.apple.security.application-groups"]])
                return "missing or incorrect Corsa App Group entitlement";

            NSFileManager *fm = NSFileManager.defaultManager;
            NSURL *library = [fm URLForDirectory:NSLibraryDirectory inDomain:NSUserDomainMask
                                appropriateForURL:nil create:NO error:nil];
            NSURL *root = [fm containerURLForSecurityApplicationGroupIdentifier:group];
            if (!root.isFileURL || !library.isFileURL)
                return "cannot resolve Corsa App Group or Library";
            *groupPath = strdup(root.fileSystemRepresentation);
            *libraryPath = strdup(library.fileSystemRepresentation);
            if (!*groupPath || !*libraryPath)
                return "cannot allocate Corsa paths";
            return NULL;
        }
        return "this protected build requires macOS 15 or later";
    }
}
