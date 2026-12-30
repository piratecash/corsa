# Android packaging

The Android application is assembled in two independent steps:

1. the official `gogio` command builds Corsa as an Android AAR with
   `-buildmode archive`;
2. the standard Android Gradle Plugin packages that AAR with the manifest and
   resources in this directory.

This keeps Android-specific resources out of `gogio`. In particular,
`app/src/main/res/mipmap-anydpi-v26/ic_launcher.xml` references a solid color
background and a separate transparent foreground PNG. The Gradle build copies
the source icon assets from `assets/icons/png` into generated resources, so
they are not duplicated here.

Use the Android targets in the repository `Makefile`; they supply all required
Gradle properties. Update the official packager with
`go get -tool gioui.org/cmd/gogio@latest`. Gradle and the Android Gradle Plugin
are pinned independently by `gradle/wrapper/gradle-wrapper.properties` and the
root `build.gradle`.

## Google Play chat rules

Run `make build-android-google` to test the rules locally. Like `make build-android`,
it writes `dist/corsa-android.apk` and displays **Corsa** on the device.
Each build replaces the previous APK at that path. The test build uses its
own package (`chat.corsa.app.test`) and profile so it can run alongside the
regular app. The target does not upload anything.

Both this test APK and the signed bundle from `make build-android-aab` use the
Go build tag `corsaplay`. They use separate AAR files. The ordinary APK targets
omit the tag, which has no effect outside Android.

The first attempt to send a message or attachment opens the chat rules.
The user must check the box and tap Send. Cancel and Android Back keep the
draft. The accepted rules version is stored in the local profile preferences.
Change `playTermsVersion` when a revision needs fresh consent.

These two builds also hide the Donate tab and let users report a contact
inside the app. Tap the flag in the contact menu to focus the description
field. Next requires at least three non-space characters, even with a
screenshot attached. Tap Next to fetch a verification image from
`corsa.chat`. Only Send submits the contact ID, the report and any optional
email or screenshot. The app never adds chat history automatically.
The verification screen offers to block the contact locally after support
confirms receipt. The checkbox starts selected and can be cleared before Send.
Other Android builds keep the Donate tab and the browser-based report form.

## JNI classes gogio does not package

`gogio -buildmode archive` compiles the Java of `gioui.org/app` alone. It
collects the `*.jar` files shipped by every other imported package — and then
uses them only in its `-buildmode exe` path, which this project does not take.
Anything else that calls into Java over JNI therefore reaches the APK only
because the Gradle module is given those jars.

Today that is `gioui.org/x/explorer`, the system file picker behind **Attach**
and **Save as…**. Without its classes `jni.LoadClass` fails inside the picker,
the call returns an error before any dialog appears, and the buttons do
nothing at all — which is exactly how it shipped until the jars were staged.

`make android-extra-jars` copies them out of the module cache (resolved with
`go list`, so they always match `go.mod`) into `dist/android-libs`, which the
Makefile passes as `-PcorsaExtraJarsDir`. Every Android target depends on it,
and the Gradle build fails with a pointer to that target when the directory is
empty rather than producing an app with dead buttons. A second package that
ships Java is one more word in `ANDROID_JAVA_PKGS`.

## Launch mode

`app/src/main/AndroidManifest.xml` deliberately differs from gogio's generated
manifest in one attribute: the activity is `singleTask`, not `singleInstance`.
A `singleInstance` activity is the only member of its task and everything it
starts opens in a task of its own — and an activity that cannot host another
in its task cannot receive that activity's result, so
`startActivityForResult` comes back as `RESULT_CANCELED` immediately. That is
the whole of the file picker, in both directions. `singleTask` keeps the same
"one instance, at the root of its task" behaviour and lets the picker answer.

## Background connection

**Console → Settings → Background connection** is Android-only and defaults
to on for new and existing profiles. Gio reports activity resume through
`ConfigEvent.Focused`. The window starts `chat.corsa.NetworkService` then,
while foreground starts are allowed, and updates it when the setting or
language changes. The service runs in the same process as the existing Go
light client. It never opens another identity or database.

The foreground service has a quiet notification channel without a badge.
Unread counts use a separate channel. On Android 13+ the app asks once
for notification permission while visible. Denial hides notifications
from the drawer but does not stop the service.

Turning the option off stops the service immediately and restores ordinary
Android process management. Existing connections may still work until Android
suspends the app. Removing the task also stops the service. It does not start
at boot or restart after process death. Doze can interrupt network access.

For Google Play, declare the `specialUse` foreground service and explain
why a live peer-to-peer session is needed for incoming messages. The manifest
contains the subtype description for review.

## Datagrams on Light

The [Light client](../../docs/protocol/datagram.md#android-and-light)
receives datagrams over outbound connections and refuses transit. Background
connection does not enable datagram sending. The [built-in console](../../docs/rpc/datagram.md)
shows endpoint support and routes without starting an HTTP server.
Per-contact selections survive a focus change and reset on process restart.
