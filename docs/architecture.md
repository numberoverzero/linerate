# Linerate architecture and socket protocol

One append thread orders all writes to a log. It **publishes** records
only after syncing them to disk. From that point, readers can see the
records and writers can receive confirmation.

```text
 Writer A ──┐
            ├──► Append queue ──► Append thread ──► Write and sync
 Writer B ──┘                                             │
                                                          ▼
 Writers ◄─────────────── confirmations ────────────── Publish
                                                          │
                                   ┌──────────────────────┴─────┐
                                   ▼                            ▼
                        Recent bytes in memory           History on disk
                                   │                            │
                                   └─────────► Readers ◄────────┘
```

The socket server and [embedded Rust API](#embedded-access) use the
same engine. Only one can own a log directory at a time.

[Worked example](#two-records-from-writer-to-reader) · [Writes](#writing-the-log) ·
[Reads](#reader-delivery) · [Socket protocol](#socket-protocol) ·
[Wire format](#wire-format) · [Storage and recovery](#storage-and-recovery)

## Two records from writer to reader

The [example client](../examples/follow.rs) starts a reader at the
**head**, the next ID to assign. On an empty log that's ID 0. A second
connection sends two records, each followed by a confirmation request
(`NOTIFY`). The writer chooses a number, called a **watermark**, for
each request.

```text
Reader                      Server                       Writer
  │                            │                            │
  ├── START_READ(HEAD) ───────►│                            │
  │◄─────────── READING(0) ────┤                            │
  │                            │◄────────── START_WRITE(0) ─┤
  │                            │◄────────────── [5][hello] ─┤
  │                            │◄────────────── NOTIFY(41) ─┤
  │                            │◄───────────── [6][world!] ─┤
  │                            │◄───────────── NOTIFY(300) ─┤
  │                     write and sync                      │
  │                    publish head = 2                     │
  │                            ├── WRITTEN(300) ───────────►│
  │◄─────────── [5][hello] ────┤
  │                            │
  └── save 1 and disconnect    │
                               │
  ┌── START_READ(1) ──────────►│
  │◄─────────── READING(1) ────┤
  │◄────────── [6][world!] ────┤
```

Here one `WRITTEN(300)` covers both requests. The reader can receive
data before or after that reply. It processes only `hello`, saves the
next ID (1) and disconnects. Reopening at 1 delivers all of `world!`,
even if some bytes had already reached the old socket.

### Record IDs and byte positions

A **data frame** carries a two-byte length and a payload. The same
bytes travel from the writer to disk, memory and readers. Commands
and replies take no space in the log.

```text
Record ID      0                    1                      2 (head)
               ┌─────┬──────────────┬─────┬────────────────┐
Frame          │  5  │    hello     │  6  │     world!     │
               └─────┴──────────────┴─────┴────────────────┘
Log byte       0     2              7     9               15 (end)
```

The reader learns its starting ID from `READING` and counts complete
records from there. No per-record ID or reader acknowledgment is needed.

## Writing the log

### Ordering records from multiple writers

Each [writer](../src/writer.rs) queues a **run** of complete frames.
A control such as `NOTIFY` ends the run. The [append thread](../src/log.rs)
keeps each run together. Here B queues a record between A's runs.
Every reader sees the same three records in queue order.

```text
Queue order           Record ID     Starting byte
A  "hello"                0               0
A  NOTIFY(41)             –               –
B  "hey"                  1               7
A  "world!"               2              12
A  NOTIFY(300)            –               –
```

A's watermarks cover only A's records. If the queue fills, writers
wait for space.

### Grouping

The append thread combines ready runs into a **group** that shares
one disk sync. It never waits for a group to fill. It checks the
512 KiB target after each whole run, so the last run can take the
group over the target. A [trim](deployment.md#trimming-and-cleanup)
ends the group and runs before any later writes.

### Publication

The thread writes the group and a [metadata slot](#segment-slots) to
one file, then calls `sync_data()` once for both. It publishes the
index, recent bytes and log bounds together so a reader that sees the
new head can immediately find the records.

```text
                       Write group and slot
                                │
                         Sync succeeds?
                         ┌──────┴──────┐
                        yes            no
                         │             └──► Stop appending
                         ▼                  No confirmation for group
                 Publish new state
                  ┌──────┴───────────┐
                  ▼                  ▼
            Wake readers     Complete requests
```

### Confirming writes

`NOTIFY(w)` requests confirmation of all preceding records on that
connection. It doesn't force a sync or make those records a transaction.
If they're already published, the request can complete immediately.

The server sends the highest completed watermark. Even across separate
syncs, `WRITTEN(300)` can be the only reply to requests 41 and 300.
A separate `WRITTEN(41)` will never follow. Confirmations say nothing
about how far readers have progressed.

## Reader delivery

`first` is the earliest readable ID. `head` is the next ID to assign.
When they match, there's nothing to read yet.

A reader asks for an ID. The server locates it once, then tracks the
**next unsent byte**. This lets a stream move between memory and disk,
even in the middle of a frame.

### The live window

All published records are on disk. A shared circular buffer, the
**live window**, also holds the most recent bytes. It starts empty on
restart. Once full, each new byte displaces the oldest byte.

Suppose the server restarts with `first=250 head=380`, then publishes
80 records. Each frame in this example takes 1 KiB.

```text
ID          0           250                     380             460
            ┌────────────┬───────────────────────┬───────────────┐
Source      │ unreadable │      disk replay      │  live window  │
            └────────────┴───────────────────────┴───────────────┘
Log KiB     0           250                     380             460
                         ↑                       ↑               ↑
                    first_byte                 floor            end
```

A [trim](deployment.md#trimming-and-cleanup) advances `first_byte`, the
first readable byte. Writes advance `end` and eventually `floor`, the
oldest byte in memory. Here a reader at 300 needs disk, one at 400
can read from memory and one at 460 waits for new data.

### Seek once by ID

When a reader opens, the server picks the nearest ID in `[first, head]`.
Here a request for 225 starts at 250 and a request for 500 starts at
460. If a trim overtakes a disk lookup, the server resolves the request
again before replying. An open stream never skips records.

Each segment has a **sparse index** with a byte position every 128
records. To find a frame on disk, the server follows at most 127 length
prefixes from the nearest preceding entry. The window tracks the lengths
of all its complete frames, so starting at one needs no disk lookup.

### Replay permits

A **replay permit** lets one reader seek or stream from disk.
`--replay-slots` sets how many are available. Opening at the head or
at a complete frame in memory needs no permit. Even a partially
evicted frame requires disk to read from its start. If the reader
needs a permit and none is free, the server replies `BUSY(0)` and closes.

Once the stream opens, the [reader task](../src/reader.rs) checks
where to get the next byte.

```text
Next unsent byte (check from top to bottom)
    ├── below first_byte  → disconnect
    ├── at end            → wait for publication
    ├── at or above floor → send from memory
    └── below floor       → permit held or available?
                               ├── yes → replay from disk
                               └── no  → disconnect
```

A slow reader can fall back to [disk replay](../src/replay.rs) and
release its permit when it catches up to the window. After a disconnect,
[resume at the saved ID](../README.md#reader-offsets).

## Embedded access

[Embedded writers](../src/embedded.rs) use the same append queue.
`sync().await` waits for publication without consuming a watermark.
For pipelined writes, `take_confirmations()?` lets a separate task
receive the latest completed watermark.

Readers pull records with `next().await` and borrow a replay permit
only during a disk operation. If none is available, retry the call
that returned `WouldBlock`.

See [Embed Linerate in Rust](../README.md#embed-linerate-in-rust) for
writer confirmations and shutdown.

## Socket protocol

TCP and [Unix domain sockets](deployment.md#unix-domain-sockets)
use the same protocol. The [server](../src/connection.rs) handles
commands in order. Starting a stream dedicates the connection to
reading or writing until it closes.

```text
                     New connection
                            ▼
                      Command mode ◄──────────────────────┐
           ┌────────────────┼─────────────────┐           │
           ▼                ▼                 ▼           │
     START_READ(n)    START_WRITE(0)    Query or trim     │
           │                │                 └── reply ──┘
     Locate record          ▼
      ┌────┴────┐       Write mode
      ▼         ▼  (no opening reply)
   READING     BUSY
      ▼         ▼
  Read mode   Close
```

### Opening a reader

Send `START_READ(n)` for records starting at ID `n`. Check the ID in
`READING(actual_id)` before processing data. The server replies even
when the reader must wait at the head.

`HEAD` (`u64::MAX`) means the head **at open**. If `GET_HEAD(0)`
returns 380 and three records arrive before you open the stream,
`START_READ(380)` includes all three. `START_READ(HEAD)` waits for 383.

Keep the sending side open. Readers may send only keepalives, and
end of input stops delivery.

### Opening a writer

Send `START_WRITE(0)` and begin sending records immediately. Interleave
`NOTIFY(w)` controls for [cumulative confirmations](#confirming-writes).
The first watermark can be any `u64`, including zero. Later values
must strictly increase on that connection.

You can request confirmation without sending new records, continue
writing while replies are in flight, or close just the sending side
and finish reading replies.

### Keepalives

Either peer can send `KEEPALIVE(0)` between frames in read or write
mode. Skip it without replying or advancing a record ID or watermark.
The server sends one after 30 seconds waiting at the head or waiting
for a writer confirmation. Incoming records alone don't reset the
writer's reply timer.

### Graceful shutdown

On a [planned stop](deployment.md#stopping-and-restarting), the server
disconnects readers and finishes queued work. A record can reach the
queue even if its `NOTIFY` doesn't. After a successful drain, the server
tries to send each writer a final `GOODBYE(n)` after any outstanding
`WRITTEN` replies.

```text
Writer                         Server
  ├── [5][hello] ───────────────►│ queued
  ├── NOTIFY(41) ───────────────►│ queued
  ├── [6][world!] ──────────────►│ queued
  ├── [3][h] ───────────────────►│ incomplete record
  │                              │ stop accepting input
  ├── [ey] ─────────────────────►│
  │                              │ sync and publish both records
  │◄─────────── WRITTEN(41) ─────┤
  │◄──────────── GOODBYE(2) ─────┤
  │◄─────────────────── FIN ─────┤ close sending side
  ├── FIN ──────────────────────►│ discard remaining input and close
```

**`n` counts committed records since `START_WRITE`**, including those
already confirmed. Here the writer can resume with `hey`. A complete
count remains valid even if the socket then resets. Without it, only
`WRITTEN` replies establish what committed. Retrying unconfirmed writes
can create duplicates.

## Wire format

All integers on the wire and on disk are **unsigned, little-endian**
and packed without padding. Offsets start at zero. Read the first two
bytes of each frame as a `u16`.

```text
First two bytes
    ├── 1...65534  → data frame, read that many payload bytes
    ├── 0          → control frame, read 2 bytes of opcode and 8 of value
    └── 65535      → invalid, close the connection
```

### Record layout

The two-byte length counts only the payload. These are the exact bytes
sent, stored and read in the [worked example](#two-records-from-writer-to-reader).

```text
Byte 0       2
     ┌───────┬───────────────────────┐
     │ N u16 │    N payload bytes    │
     └───────┴───────────────────────┘

Log byte     Length   Payload
       0     05 00    68 65 6c 6c 6f       "hello"
       7     06 00    77 6f 72 6c 64 21    "world!"
```

### Control frames

A [control frame](../src/lib.rs) always occupies 12 bytes. The tables
list opcodes in decimal. Where a control shows `(0)`, all eight
value bytes must be zero.

```text
Byte 0       2            4                       12
     ┌───────┬────────────┬────────────────────────┐
     │ 00 00 │ opcode u16 │        value u64       │
     └───────┴────────────┴────────────────────────┘

START_READ(1)      00 00  0c 00  01 00 00 00 00 00 00 00
READING(1)         00 00  0e 00  01 00 00 00 00 00 00 00
START_READ(HEAD)   00 00  0c 00  ff ff ff ff ff ff ff ff
NOTIFY(300)        00 00  02 00  2c 01 00 00 00 00 00 00
WRITTEN(300)       00 00  04 00  2c 01 00 00 00 00 00 00
GOODBYE(2)         00 00  10 00  02 00 00 00 00 00 00 00
```

### Commands and replies

| Op | Client command | Op | Server reply |
| ---: | --- | ---: | --- |
| 5 | `GET_HEAD(0)` | 8 | `HEAD_REPLY(head)` |
| 6 | `GET_FIRST(0)` | 9 | `FIRST(first)` |
| 7 | `TRIM_BEFORE(n)` with `n <= head` | 10 | `TRIMMED(max(first, n))` |
| 7 | `TRIM_BEFORE(n)` with `n > head` | 11 | `INVALID_OFFSET(head)` |
| 12 | `START_READ(n)` | 14 | `READING(actual_id)` then data |
| 12 | `START_READ(n)` when a needed permit is unavailable | 15 | `BUSY(0)` then close |
| 13 | `START_WRITE(0)` | — | No reply |

Each query samples the published state independently. Queries and
[trims](deployment.md#trimming-and-cleanup) leave the connection in
command mode, including after `INVALID_OFFSET`. If a command reply is
lost, reconnect before retrying.

### Stream controls

| Op | Control | Sender | Meaning |
| ---: | --- | --- | --- |
| 1 | `KEEPALIVE(0)` | Either peer | No reply |
| 2 | `NOTIFY(w)` | Writer | Request confirmation of preceding writes |
| 4 | `WRITTEN(w)` | Server to writer | Synced and published through watermark `w` |
| 16 | `GOODBYE(n)` | Server to writer | Final count of committed records on this connection |

Data flows from server to reader or from writer to server. Invalid
framing, an unknown opcode, a frame in the wrong mode or direction,
or a non-increasing watermark closes the connection.

### Short reads and disconnects

A socket read can split any field or return several frames. Decode
complete frames and keep the remaining bytes until the next read.

```text
Read 1   00 00  0e 00  00 00 00 00 00 00 00 00  05
         Decode READING(0), keep 05
Read 2   00 68 65 6c 6c 6f  06 00 77 6f
         Emit ID 0 ("hello"), keep 06 00 77 6f
Read 3   72 6c 64 21
         Emit ID 1 ("world!"), expect ID 2 next
```

A timeout can leave a partial frame on the same connection. After
a disconnect, discard the fragment and resume from the first ID
still needed.

## Storage and recovery

The `retention` file tells Linerate where reading begins. Numbered
**segments** store the records and mark the end of each file's data.

### Log directory

The [storage layer](../src/segments.rs) locks the log directory on
Linux and `.linerate-lock` inside it on Windows. Segment filenames
use a 16-digit decimal number followed by `.seg`.

```text
data/
  retention              first readable ID and first required segment
  0000000000000000.seg   [################]  complete
  0000000000000001.seg   [################]  complete
  0000000000000002.seg   [######..........]  active
  0000000000000003.seg   [................]  prepared spare
```

### Preparing and switching segments

A worker prepares one spare by filling `.linerate-preparing` with
zeros, syncing it and renaming it to the next segment number. When a
group won't fit, the append thread waits for the spare if necessary
and writes the whole group there.

```text
On disk     Data area                      Slot 0     Slot 1
File 0      ...[   X   ][   Y   ]......    [   Y  ]   [  X  ]
File 1      [   Z   ]..................    [unused]   [  Z  ]

Reader      ...[   X   ][   Y   ][   Z   ]
                                 ↑
                                 first frame from file 1
```

Log byte positions skip unused tails and metadata. Byte zero is the
start of the first retained segment at startup. That can change on
restart, which is why readers save record IDs.

### Durability

Even without a confirmation request, Linerate syncs every group before
publication. The filesystem and device must honor flushes. Linux also
syncs the directory after creating `retention` and renaming segments.
Windows omits that sync, so new filenames have weaker crash protection.

### Segment file layout

Each segment has 64 MiB for frames followed by two 4 KiB metadata
**slots**. Here the first group contains `hello` and `world!`.

```text
File byte 0       7        15                  64 MiB   +4 KiB   +8 KiB
          ┌───────┬────────┬──────────────────────┬────────┬────────┐
          │ hello │ world! │     unused tail      │ slot 0 │ slot 1 │
          └───────┴────────┴──────────────────────┴────────┴────────┘
          ◄────────────── data area ─────────────►◄─── metadata ────►
```

### Segment slots

Each group advances the generation by one and replaces the older
slot. Odd generations use slot 1 and even generations use slot 0.
The first group writes generation 1 at these offsets within slot 1.

```text
Byte  +0                              +4
      ┌───────────────────────────────────────────────────────────────┐
   0  │                     generation = 1 (u64)                      │
      ├───────────────────────────────────────────────────────────────┤
   8  │                        start = 0 (u64)                        │
      ├───────────────────────────────────────────────────────────────┤
  16  │                        end = 15 (u64)                         │
      ├───────────────────────────────┬───────────────────────────────┤
  24  │   group CRC32 = 0x14b331ff    │    slot CRC32 = 0xddcfb5d5    │
      └───────────────────────────────┴───────────────────────────────┘
  32  unused through byte 4095
```

The group CRC32 covers file bytes `[start, end)`, including frame
lengths. The slot CRC32 covers slot bytes 0–27. Both are `u32` values.

Call the first group A, then append `hey` as B and `hi` as C. The
frames stay in place, but only the last two groups retain checksums.

```text
After sync    Data frames       Slot 0               Slot 1
───────────   ───────────────   ──────────────────   ──────────────────
Empty         (empty)           empty                empty
Group A       [ A ]             empty                gen 1  A  [0, 15)
Group B       [ A ][ B ]        gen 2  B  [15, 20)   gen 1  A  [0, 15)
Group C       [ A ][ B ][ C ]   gen 2  B  [15, 20)   gen 3  C  [20, 24)
```

### Retention file layout

The 8 KiB [retention file](../src/retention.rs) starts with generations
0 and 1, both pointing to ID 0 in segment 0. A [trim](deployment.md#trimming-and-cleanup)
that advances `first` syncs the next generation before publishing it.

A trim can fall inside a segment. In the [reader example](#the-live-window),
recovery must count frames from `base_id = 0` but allow reads only
from `first = 250`.

```text
File byte 0                           4096                          8192
          ┌─────────────────────────────┬─────────────────────────────┐
          │ slot 0   gen 2   first 250  │  slot 1   gen 1   first 0   │
          └─────────────────────────────┴─────────────────────────────┘

Slot 0
Byte  +0                              +4
      ┌───────────────────────────────────────────────────────────────┐
   0  │                     generation = 2 (u64)                      │
      ├───────────────────────────────────────────────────────────────┤
   8  │            first retained segment number = 0 (u64)            │
      ├───────────────────────────────────────────────────────────────┤
  16  │          ID at segment byte zero, base_id = 0 (u64)           │
      ├───────────────────────────────────────────────────────────────┤
  24  │             first readable ID, first = 250 (u64)              │
      ├───────────────────────────────┬───────────────────────────────┘
  32  │    slot CRC32 = 0x4f64503a    │
      └───────────────────────────────┘
  36  unused through byte 4095
```

The CRC32 (`u32`) covers slot bytes 0–31. Both slots must be valid
with consecutive generations. After initialization, `first` must
advance. Using an older slot could expose trimmed records.

### Recovering the log

1. **Find the start.** The newer retention slot selects the first
   required segment. From there, segment numbers must be consecutive
   and files must have the expected size. Older files await cleanup.
2. **Find each end.** A segment slot is empty if its first 32 bytes
   are zero. For each populated slot, check the generation, slot number,
   group range and both CRCs. The table below gives the scan limit.
3. **Rebuild the index.** Walk complete frames up to each limit, counting
   from `base_id` to recover `head`. Reject invalid lengths and partial
   frames. The first segment must reach `first`, which can be just past
   its last record.
4. **Resume appending.** Discard unfinished `.linerate-preparing` and
   reuse or prepare a spare. A crash can leave an empty active segment
   followed by an empty spare. An empty segment followed by records is
   invalid.

| Populated slots | Required state | Scan up to |
| ---: | --- | --- |
| 0 | Both empty | Byte 0 |
| 1 | Generation 1 in slot 1, starting at byte 0 | End of that group |
| 2 | Consecutive generations describing adjacent groups | End of the newer group |

### An interrupted flush

If a crash interrupts group C, recovery checks both slots. C's frames
occupy bytes 20–23 and its metadata replaces A's in slot 1.

```text
Slot 1 after restart
    ├── Still describes A, both A and B validate → scan through B (20)
    ├── Now describes C, both B and C validate   → scan through C (24)
    ├── C's offsets with A's old checksums       → slot CRC fails, stop
    └── Valid slot for C but damaged frames      → group CRC fails, stop
```

A failed check stops startup. Falling back to B could lose a confirmed
write. Conversely, a valid C survives even if the writer missed its
reply. After a restore, [verify the recovered bounds](deployment.md#backup-and-restore)
against the snapshot.
