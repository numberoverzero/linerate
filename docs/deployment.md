# Operating Linerate

[Start a server](#start-a-server) · [Size the log](#resource-limits) ·
[Restart](#stopping-and-restarting) · [Back up and restore](#backup-and-restore) ·
[Trim history](#trimming-and-cleanup) ·
[Troubleshoot](#when-appending-stops)

## Start a server

Build with a current Rust toolchain on Linux or Windows. On Windows,
use `target\release\linerate.exe` with the same arguments.

```sh
cargo build --release
target/release/linerate --log data --listen 127.0.0.1:7410 --window-mib 32 --replay-slots 16
```

Supply each option once. Use a dedicated directory for `--log`.
Linerate creates it if the parent exists and locks it while running.
Both [sizing options](#live-window-and-replay-slots) take positive integers.

**Restrict `--listen` to trusted clients.** Anyone who can connect
over TCP or a [Unix socket](#unix-domain-sockets) can trim history.

**Wait for the startup line on stderr.** The socket binds before
[recovery](architecture.md#recovering-the-log) finishes. Here the
first readable ID is 250 and the next write will get ID 380.

```text
data listen=127.0.0.1:7410 first=250 head=380
```

### Unix domain sockets

Use `--listen unix:linerate.sock` in a trusted directory outside the
log. Pass `"linerate.sock"` to the Rust client's `connect_unix`.
The server removes its socket on normal shutdown and refuses to replace
an existing path. After a crash, verify the socket is stale before
removing it.

## Resource limits

### Disk space

A fresh log needs **128 MiB plus 24 KiB** for two
[segments](architecture.md#segment-file-layout) (active and spare)
and the `retention` file. Each segment takes 64 MiB plus 8 KiB.
Use storage that [honors flushes](architecture.md#durability).

History grows until you [trim it](#trimming-and-cleanup). Multiply
the incoming bytes per second, including two length bytes per record,
by the seconds of history you need. Allow room for partially filled
segments, the spare and files awaiting cleanup. If the spare allocation
fails, writes stop at the next switch.

### Live window and replay slots

`--window-mib` sets the size of the shared live window. At 128 MiB/s
of framed input, a 32 MiB window lets a caught-up reader pause for
about 250 ms without needing disk. Allow room for bursts and existing lag.

Set `--replay-slots` for peak concurrent disk readers, especially
after a restart when the window is empty. Readers at the head or at
a [complete frame in memory](architecture.md#seek-once-by-id) need
no slot. When all slots are busy, a reader that needs disk gets `BUSY`
(`WouldBlock`) at open or disconnects midstream.
[Reconnect at the saved ID](../README.md#reader-offsets).

### Startup buffers

The server reserves the window, 512 KiB per replay slot and 4 MiB plus
640 KiB of shared buffers. That's **about 44.6 MiB** for the example
above. Allow extra memory for dynamic buffers and
[indexes](architecture.md#seek-once-by-id). Each segment needs eight
index bytes per 128 records. The window tracks a two-byte length per
complete frame.

## Stopping and restarting

Use Ctrl-C or, on Linux, SIGTERM. The server disconnects readers and
finishes queued writes and trims. Connections then share one second
for [final replies](architecture.md#graceful-shutdown). Allow additional
time for disk syncs and storage workers to finish.

Wait for exit status 0 and record the bounds from stderr.

```text
stopping
stopped first=250 head=380
```

Restart with the same `--log` path and compare the startup bounds.
After a forced stop, [recovery](architecture.md#an-interrupted-flush)
can include records whose writers missed confirmation.

## Backup and restore

1. Stop the server. Save the **whole log directory**, including
   `retention`, and the final `first` and `head`. Save application
   checkpoints separately.
2. Restore offline from one consistent snapshot. Verify the files
   against the snapshot before starting the server.
3. Compare the startup bounds with the saved values. A gap in required
   segments stops startup, but a missing tail can leave a valid,
   shorter log.

## Trimming and cleanup

`trim_before(n)` removes access to IDs below `n`. Back up first if you
need that history. To preserve every reader's place, use the smallest
saved **next** ID.

```rust
use linerate::Connection;

fn retain_from(addr: &str, next_a: u64, next_b: u64) -> std::io::Result<u64> {
    let mut conn = Connection::connect(addr)?;
    conn.trim_before(next_a.min(next_b))
}
```

Trims share the append queue. Writes wait while the server locates
and saves the new boundary.

```text
trim_before(n)
    ├── n ≤ first  → return current first
    ├── n > head   → InvalidInput
    └── otherwise  → sync retention → publish first = n
                                        ├── return n
                                        ├── wake readers
                                        └── queue file cleanup
```

A successful reply means the boundary is durable. If the reply is lost,
reconnect and retry the same ID. To clear current history, pass the
numeric result of `conn.head()?`. Later writes stay readable. Embedded
logs offer `log.trim_before(n).await?`.

* **Readers** with unsent bytes below the boundary disconnect, possibly
  mid-record. Bytes already sent can still arrive. Embedded readers
  overtaken by a trim get `ConnectionAborted`. Check the accepted offset
  on reopen.
* **Disk space** returns as Linerate deletes whole obsolete segments
  in the background. It keeps the segment containing the boundary,
  the active segment and the spare. Leave file deletion to Linerate.

## When appending stops

Check stderr even if the server still accepts connections.

| Message | Effect and action |
| --- | --- |
| `append stopped` | A file switch, write or sync failed. The server closes writers, leaves published records readable and drops trim requests without a reply. Fix the storage problem and restart. |
| `append stopped: trim failed` | The server shuts down. Fix the reported error and restart to validate the retained boundary. |
| `cleanup failed` | Writes can continue. Check free space and the file error. Cleanup retries automatically. |

## Building for Windows on Linux

With an x86-64 MinGW linker on `PATH`, run `rustup target add x86_64-pc-windows-gnu`
then `cargo win`. The executable is `target/x86_64-pc-windows-gnu/release/linerate.exe`.
