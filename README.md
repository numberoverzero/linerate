# Linerate

Linerate stores one append-only log on one machine. Writers append
records of 1 to 65,534 bytes. Linerate assigns consecutive IDs starting
at zero and syncs records to disk before readers can see them. Each
reader can replay history, follow new records and resume independently.

Run a server over TCP or a Unix domain socket, or
[embed the engine in Rust](#embed-linerate-in-rust).

[Run the example](#run-the-example) · [Rust client](#using-the-rust-client) ·
[Architecture and protocol](docs/architecture.md) · [Deployment](docs/deployment.md)

## Run the example

On Linux or Windows you'll need Git, a current Rust toolchain and just
over 128 MiB of disk for a fresh log.

```sh
git clone https://github.com/numberoverzero/linerate.git
cd linerate
cargo run --release -- --log target/demo --listen 127.0.0.1:7410 --window-mib 32 --replay-slots 16
```

Wait for the startup line. On an empty log, the first readable ID
(`first`) and the next ID to assign (`head`) are both zero.

```text
target/demo listen=127.0.0.1:7410 first=0 head=0
```

Run the [example client](examples/follow.rs) from the repository root
in a second terminal.

```sh
cargo run --release --example follow
```

```text
read 0 hello
resume at 1
read 1 world!
```

The client writes two records, reads `hello`, then reconnects at ID 1
to read `world!`. Run it again and the IDs continue from 2.
[See the exchange on the wire](docs/architecture.md#two-records-from-writer-to-reader).

Leave the server running for the Rust client example. Press Ctrl-C
to [stop it](docs/deployment.md#stopping-and-restarting) when you're done.

## Using the Rust client

Add Linerate to your project's `Cargo.toml`.

```toml
[dependencies]
linerate = { git = "https://github.com/numberoverzero/linerate.git" }
```

The [client](src/client.rs) is blocking. Use separate connections to
read and write concurrently.

### Write and read

Open the reader at `HEAD` before writing so it sees both new records,
even on a log with history. This example assumes a single writer.

```rust
use linerate::{HEAD, Reader, Writer};

fn main() -> std::io::Result<()> {
    let addr = "127.0.0.1:7410";
    let mut reader = Reader::connect(addr, HEAD)?;
    let mut writer = Writer::connect(addr)?;
    writer.write(b"hello")?;
    writer.write(b"world!")?;
    writer.flush()?;

    assert_eq!(reader.next()?.payload, b"hello");
    let saved = reader.next_offset();
    drop(reader);

    let mut resumed = Reader::connect(addr, saved)?;
    assert_eq!(resumed.next_offset(), saved);
    assert_eq!(resumed.next()?.payload, b"world!");
    Ok(())
}
```

`write` buffers records. There's no flush timer, so call `flush` to
send pending bytes to the socket. To find out when the records are
durable, use [`notify`](#writer-watermarks).

### Reader offsets

An **offset** is the next ID to read. Start at `0` for all available
history or `HEAD` for new records only. At the head, `next()` waits.
It returns a record with an `id` and a borrowed `payload`. Copy the
payload if you need it across reads.

```text
       first        saved          head
         ↓            ↓              ↓
ID       0            1              2
      [hello]      [world!]      wait here
```

Save `next_offset()` **after processing** each record. If you crash
before saving, you may see that record again. Reopening at `HEAD`
can skip everything written while you were away.

On reconnect, ask for the saved ID and check `next_offset()` before
reading. The server picks the nearest position in `[first, head]`.
If you ask for 225 and get 250, records 225–249 are unavailable.
A lower ID means you asked past the head.

Use `Connection::connect(addr)?` to query `first()` or `head()`.
`start_read(offset)` and `start_write()` consume the connection.
On Unix, `Connection`, `Reader` and `Writer` also offer
[`connect_unix`](docs/deployment.md#unix-domain-sockets).

### Writer watermarks

A **watermark** is a `u64` you choose for a confirmation request.
Each `notify(w)` flushes the writer and covers all preceding records
on that connection. Use strictly increasing values.

The [example client](examples/follow.rs) calls `notify(41)` after
`hello` and `notify(300)` after `world!`. The server can
[combine replies](docs/architecture.md#confirming-writes), so the
first reply may already cover both records.

| Reply from `recv_confirmation()` | What it means |
| --- | --- |
| `Confirmation::Written(41)` | `hello` is durable. Keep reading. |
| `Confirmation::Written(300)` | Both records are durable. Stop waiting for 41. |
| `Confirmation::Goodbye(n)` | The server shut down after committing the first **`n` records** on this connection, including any already confirmed. |

With `Goodbye(1)`, resend only `world!`. If the connection breaks
without a final count, retrying unconfirmed records can duplicate them.
Use `writer.split()?` to read confirmations on a separate thread.

### Timeouts and disconnects

`set_timeout(duration)` applies per socket operation. A single `next()`
or `recv_confirmation()` can span multiple reads and skip
[keepalives](docs/architecture.md#keepalives).

| What happened | What to do |
| --- | --- |
| Opening a reader returns `WouldBlock` | Reconnect at the same ID when [replay capacity](docs/deployment.md#resource-limits) frees up. |
| A stream read times out | Retry the same call. The client keeps partial input. |
| A reader disconnects | Reconnect at your last saved offset and check the accepted ID. |
| A command reply is lost or a record write fails during I/O | Reconnect before sending more. |
| `write` or `notify` returns `InvalidInput` | Check the payload length or use a higher watermark. |
| `notify` times out | The request may be buffered. Use a higher mark for the next request. |

## Embed Linerate in Rust

To run without a server, add Linerate and Tokio to `Cargo.toml`.

```toml
[dependencies]
linerate = { git = "https://github.com/numberoverzero/linerate.git" }
tokio = { version = "1", features = ["rt", "macros"] }
```

```rust
use linerate::Log;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let log = Log::open("data", 32, 16)?;
    let start = log.head()?;
    let mut writer = log.writer();
    writer.write(b"hello").await?;
    writer.close().await?;

    let mut reader = log.reader(start).await?;
    assert_eq!(reader.next().await?.payload, b"hello");
    log.close()
}
```

Run [the embedded example](examples/embedded.rs) with
`cargo run --release --example embedded`.

`Log::open(path, window_mib, replay_slots)` locks the directory for
one owner. Use positive values for the
[window size and replay slots](docs/deployment.md#live-window-and-replay-slots).
Opening and closing the log are blocking operations.

**Close each writer explicitly.** Dropping it discards buffered records.
`flush().await` submits them, `sync().await` waits for durability and
`close().await` syncs and consumes the writer. For pipelined writes, use
`notify` and `recv_confirmation` with the same watermark rules as above.

Readers use the same [offsets](#reader-offsets). On `WouldBlock`,
retry the same call. Use `log.close()` to drain queued work and report
worker errors.
