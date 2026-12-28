# Corsa for iPhone

The shared Corsa scheme builds the Go client as a static library and hosts
its Gio view in UIKit. It targets arm64 iPhones running iOS 16 or later.
Use Xcode with the iOS SDK and the Go version in [go.mod](../../go.mod).
Run the commands below from the repository root.

## Local checks

- `make build-ios` builds an unsigned Release app for the device SDK.
- `make build-ios-simulator` builds a Debug app for an Apple silicon Mac.
  Install an iOS simulator runtime in Xcode and boot one iPhone simulator.
  To run the build, use

  ```sh
  xcrun simctl install booted dist/ios/DerivedData/Build/Products/Debug-iphonesimulator/Corsa.app
  xcrun simctl launch booted chat.corsa
  ```

The simulator build selects the simulator Metal libraries in a private copy
of Gio's shader module in DerivedData. Recheck that selection when updating Gio.

## Signing and export

Sign in to Xcode with access to the team that owns `chat.corsa`.
The defaults in [Corsa.xcconfig](Corsa.xcconfig) use automatic signing.
The Make targets take the marketing version from [config.go](../../internal/core/config/config.go).
Match the App Store Connect version to that value. Increase `IOS_BUILD_NUMBER`
for each subsequent upload of the same version.

```sh
make export-ios IOS_BUILD_NUMBER=2
```

This runs the release checks, archives the app, and exports an App Store
Connect IPA locally. Xcode can contact Apple to provision and sign the app.
The target stops before upload. For an archive alone, use
`make build-ios-release IOS_BUILD_NUMBER=2`.

- Archive at `dist/ios/Corsa-<version>-<build>.xcarchive`
- Package at `dist/ios/export-<version>-<build>/Corsa.ipa`

Use Transporter for the IPA or Organizer for the archive. For direct device
testing, run the scheme on an iPhone from Xcode or use TestFlight.

## Before submission

- Test a clean install on an iPhone. Exchange contact links, messages and
  files with a second identity. Check relaunch, lock and resume, and network
  changes. Keep both apps open for live delivery. This client has no push
  notification service. Its profile lives in the app container under
  `Library/Application Support/Corsa` and is excluded from automatic backup.
- Check the [P2P privacy policy](https://corsa.chat/privacy/p2p/en.html)
  and support contact. Confirm the privacy manifest and App Privacy answers
  against the shipped code and data retained by any operated services.
- Complete [Apple's export compliance questionnaire](https://developer.apple.com/help/app-store-connect/manage-app-information/determine-and-upload-app-encryption-documentation/).
  The app ships Go cryptography. See the [encryption overview](../../docs/encryption.md)
  and [layered message protocol](../../docs/protocol/layered-encryption.md).
  The project leaves `ITSAppUsesNonExemptEncryption` unset pending classification.
- Provide screenshots and instructions for the reviewer to exchange a message
  between two devices. Verify that the selected build and release settings
  match the intended rollout.
