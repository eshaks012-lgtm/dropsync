# DropSync

DropSync is a resumable HTTP/1.1 file-transfer implementation for Windows.
The receiver stages chunks on disk, persists committed state before
acknowledging each chunk, and verifies the complete SHA-256 digest before
finalizing the destination file.

## Build and test

```sh
cargo test --workspace
cargo build --release --workspace
```

The Windows build produces `dropsyncd.exe` (receiver) and `dropsync.exe`
(sender).

## Run a transfer

Start the receiver with a bearer token and an output directory:

```powershell
$env:DROPSYNC_AUTH_TOKEN = "choose-a-long-random-token"
.\dropsyncd.exe --bind 0.0.0.0:5242 --data-dir .\DropSync
```

Send a file or directory from another terminal:

```powershell
$env:DROPSYNC_AUTH_TOKEN = "choose-a-long-random-token"
.\dropsync.exe --remote http://192.168.1.10:5242 --path .\Photos --conflict-policy rename
```

Use the same token on both devices. HTTP bearer tokens are not encrypted, so
use DropSync only on a trusted network or through an authenticated USB
forwarding connection. Transfer state and staging files are stored below
`<data-dir>\.dropsync`; interrupted uploads can be resumed by rerunning the
sender with the same source, destination, server, and chunk-size settings.

## Android app

The Android app is under `android/`. It uses the Storage Access Framework to
select files and destination folders, Room to persist transfer state, and a
foreground service for sending and receiving. Build and run its unit tests
with Java 17, Gradle 8.9, and Android SDK platform 35:

```sh
gradle --project-dir android :app:testDebugUnitTest :app:assembleDebug
```

The debug APK is written to
`android/app/build/outputs/apk/debug/app-debug.apk`. GitHub Actions also
builds and uploads it as the `DropSync-Android-debug` artifact.

The Android backend stages incoming data in the app's private storage and
streams chunks through a fixed 64 KiB buffer. To bound the committed-chunk
bitmap and response size, it currently limits transfers to 65,536 chunks
(512 GiB at the default 8 MiB chunk size). SAF providers may not support
atomic replacement or durable sync; finalization copies the verified staging
file to the selected provider, so its crash guarantees depend on that provider.