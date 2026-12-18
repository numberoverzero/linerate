use crate::{
    ring::Ring,
    segments::{self, Boundary, FileExt, Sink},
};
use bytes::Bytes;
use std::{
    collections::VecDeque,
    fs::File,
    io,
    path::Path,
    sync::{Arc, mpsc as std_mpsc},
    thread::JoinHandle,
    time::Duration,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};

const STRIDE: u64 = 128;
const WALK_BUFFER: usize = 64 * 1024;
const CLEANUP_RETRY: Duration = Duration::from_secs(5);
// Runs, notification requests and trims share the append queue.
const QUEUE_ITEMS: usize = 256;
// Check the target after each complete run. See docs/architecture.md#grouping.
const GROUP_TARGET: usize = 512 * 1024;
// Both local and socket writers submit at most this many complete frame bytes.
pub const MAX_RUN: usize = 128 * 1024;
pub const GROUP_BUFFER: usize = GROUP_TARGET + MAX_RUN;
// Bound collection even when controls arrive continuously without more data.
const MAX_NOTIFY_PER_GROUP: usize = 4096;

// A group rolls to a fresh segment as a unit.
const _: () = assert!(GROUP_BUFFER as u64 <= segments::CAPACITY);

pub enum Input {
    Records(Bytes),
    Notify(watch::Sender<u64>, u64),
    Trim {
        before: u64,
        reply: oneshot::Sender<TrimResult>,
    },
}

pub enum TrimResult {
    Trimmed(u64),
    BeyondHead(u64),
}

struct Segment {
    number: usize,
    base_id: u64,
    start: u64,
    index: Vec<u64>,
}

pub struct Published {
    pub head: u64,
    pub end: u64,
    pub floor: u64,
    pub first_id: u64,
    pub first_byte: u64,
    pub ring: Ring,
    // The byte floor can split a frame. Keep lengths only for complete frames,
    // starting at live_byte and ending just before head.
    live_byte: u64,
    live_lengths: VecDeque<u16>,
    segments: VecDeque<Segment>,
}

impl Published {
    fn segment_at(&self, id: u64) -> usize {
        self.segments.partition_point(|s| s.base_id <= id) - 1
    }

    pub fn seek_start(&self, id: u64) -> (u64, u64) {
        if id == self.head {
            return (self.end, 0);
        }
        if id == self.first_id {
            return (self.first_byte, 0);
        }
        let segment = &self.segments[self.segment_at(id)];
        let local = id - segment.base_id;
        let pos = segment.index[(local / STRIDE) as usize];
        let skip = local % STRIDE;
        let live_id = self.head - self.live_lengths.len() as u64;
        if skip == 0 || id < live_id {
            return (pos, skip);
        }

        // If the sparse entry has fallen out of the ring, start at live_byte
        // and sum lengths from the front of the queue instead.
        let target = (id - live_id) as usize;
        let from = target.saturating_sub(skip as usize);
        let mut pos = pos.max(self.live_byte);
        for &len in self.live_lengths.range(from..target) {
            pos += 2 + u64::from(len);
        }
        (pos, 0)
    }

    // Logical positions omit unused tails and segment slots.
    pub fn locate(&self, pos: u64) -> Option<(usize, u64, u64)> {
        if pos >= self.end {
            return None;
        }
        let i = self
            .segments
            .partition_point(|s| s.start <= pos)
            .checked_sub(1)?;
        let segment = &self.segments[i];
        let end = self.segments.get(i + 1).map_or(self.end, |s| s.start);
        Some((segment.number, pos - segment.start, end - pos))
    }

    fn start_segment(&mut self, number: usize) {
        self.segments.push_back(Segment {
            number,
            base_id: self.head,
            start: self.end,
            index: Vec::new(),
        });
    }

    fn add_record(&mut self, pos: u64) {
        let segment = self.segments.back_mut().unwrap();
        if (self.head - segment.base_id).is_multiple_of(STRIDE) {
            segment.index.push(pos);
        }
        self.head += 1;
    }

    fn publish(&mut self, bytes: &[u8]) {
        let start = self.end;
        self.end += bytes.len() as u64;
        self.floor = self
            .floor
            .max(self.end.saturating_sub(self.ring.capacity()));
        // A whole group fits in the ring, so evict old lengths before pushing.
        debug_assert!(self.floor <= start);
        while self.live_byte < self.floor {
            let len = self.live_lengths.pop_front().unwrap();
            self.live_byte += 2 + u64::from(len);
        }

        let mut pos = 0;
        while pos < bytes.len() {
            self.add_record(start + pos as u64);
            let len = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]);
            self.live_lengths.push_back(len);
            pos += 2 + len as usize;
        }
        self.ring.publish(start, bytes);
    }
}

#[derive(Clone)]
pub struct Log {
    pub root: Arc<Path>,
    pub input: mpsc::Sender<Input>,
    pub published: watch::Receiver<Published>,
}

pub struct Workers {
    _lock: Arc<File>,
    pub trim_failed: Arc<Notify>,
    append: JoinHandle<io::Result<()>>,
    prepare: JoinHandle<()>,
    cleanup: JoinHandle<()>,
}

impl Workers {
    // The directory lock stays alive through the last join, even on failure.
    pub fn join(self, after_append: impl FnOnce(bool)) -> io::Result<()> {
        let result = self
            .append
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("append thread panicked")));
        after_append(result.is_ok());
        let prepared = self.prepare.join();
        let cleaned = self.cleanup.join();
        result?;
        prepared.map_err(|_| io::Error::other("prepare thread panicked"))?;
        cleaned.map_err(|_| io::Error::other("cleanup thread panicked"))
    }
}

// Both startup and seek walk length prefixes. Skip large payloads without
// reading the entire frame or issuing a separate syscall for every header.
pub fn walk(
    file: &File,
    buf: &mut [u8],
    mut pos: u64,
    end: u64,
    limit: u64,
    mut visit: impl FnMut(u64),
) -> io::Result<u64> {
    let mut base = 0;
    let mut buffered_end = 0;
    let mut remaining = limit;
    while remaining != 0 && pos < end {
        if pos + 2 > buffered_end {
            let n = (end - pos).min(buf.len() as u64) as usize;
            if n < 2 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "partial record header",
                ));
            }
            file.read_exact_at(&mut buf[..n], pos)?;
            base = pos;
            buffered_end = pos + n as u64;
        }
        let i = (pos - base) as usize;
        let len = u16::from_le_bytes([buf[i], buf[i + 1]]);
        let next = pos + 2 + len as u64;
        if len == 0 || len == u16::MAX || next > end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid record at byte {pos}"),
            ));
        }
        visit(pos);
        pos = next;
        remaining -= 1;
    }
    Ok(pos)
}

pub fn open(
    path: &Path,
    ring: Ring,
    mut bytes: Vec<u8>,
    report: impl FnOnce(&io::Error) + Send + 'static,
) -> io::Result<(Log, Workers)> {
    bytes.clear();
    let mut state = Published {
        head: 0,
        end: 0,
        segments: VecDeque::new(),
        first_id: 0,
        first_byte: 0,
        ring,
        floor: 0,
        live_byte: 0,
        live_lengths: VecDeque::new(),
    };
    let (sink, obsolete, prepare) = Sink::open(path, |boundary, file, len| {
        let first = state.segments.is_empty();
        if first {
            state.head = boundary.base_id;
            state.first_id = boundary.first_id;
        }
        state.start_segment(boundary.segment + state.segments.len());
        let base = state.end;
        walk(file, &mut [0; WALK_BUFFER], 0, len, u64::MAX, |pos| {
            if state.head == state.first_id {
                state.first_byte = base + pos;
            }
            state.add_record(base + pos)
        })?;
        state.end += len;
        if first && state.head < state.first_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "trim beyond boundary segment",
            ));
        }
        if state.head == state.first_id {
            state.first_byte = state.end;
        }
        Ok(())
    })?;
    state.floor = state.end;
    state.live_byte = state.end;
    let (publisher, published) = watch::channel(state);
    let (input, rx) = mpsc::channel(QUEUE_ITEMS);
    let log = Log {
        root: path.into(),
        published,
        input,
    };
    let lock = sink.lock.clone();
    let (cleanup, cleaner) = Cleanup::start(log.root.clone(), obsolete)?;
    let trim_failed = Arc::new(Notify::new());
    let fatal = trim_failed.clone();
    let append = std::thread::Builder::new()
        .name("append".into())
        .spawn(move || append(sink, rx, publisher, cleanup, bytes, fatal).inspect_err(report))?;
    Ok((
        log,
        Workers {
            _lock: lock,
            trim_failed,
            append,
            prepare,
            cleanup: cleaner,
        },
    ))
}

fn append(
    mut sink: Sink,
    mut rx: mpsc::Receiver<Input>,
    published: watch::Sender<Published>,
    cleanup: Cleanup,
    mut bytes: Vec<u8>,
    fatal: Arc<Notify>,
) -> io::Result<()> {
    let mut pending: Vec<(watch::Sender<u64>, u64)> = Vec::with_capacity(MAX_NOTIFY_PER_GROUP);
    while let Some(mut item) = rx.blocking_recv() {
        let mut trim = None;
        let mut notifications = 0;
        loop {
            match item {
                Input::Records(data) => bytes.extend_from_slice(&data),
                Input::Notify(done, watermark) => {
                    notifications += 1;
                    if let Some((_, latest)) = pending
                        .iter_mut()
                        .rev()
                        .find(|(tx, _)| tx.same_channel(&done))
                    {
                        *latest = watermark;
                    } else {
                        pending.push((done, watermark));
                    }
                    if notifications == MAX_NOTIFY_PER_GROUP {
                        break;
                    }
                }
                Input::Trim { before, reply } => {
                    trim = Some((before, reply));
                    break;
                }
            }
            if bytes.is_empty() || bytes.len() >= GROUP_TARGET {
                break;
            }
            let Ok(next) = rx.try_recv() else { break };
            item = next;
        }
        if !bytes.is_empty() {
            let rolled = sink.commit(&bytes)?;
            published.send_modify(|state| {
                if rolled {
                    state.start_segment(state.segments.back().unwrap().number + 1);
                }
                state.publish(&bytes);
            });
            bytes.clear();
        }
        for (done, watermark) in pending.drain(..) {
            let _ = done.send(watermark);
        }
        if let Some((before, reply)) = trim {
            match trim_before(before, &mut sink, &published, &cleanup) {
                Ok(result) => {
                    let _ = reply.send(result);
                }
                Err(e) => {
                    // A failed sync can leave an uncertain horizon. Stop serving.
                    rx.close();
                    fatal.notify_one();
                    return Err(io::Error::new(e.kind(), format!("trim failed: {e}")));
                }
            }
        }
    }
    Ok(())
}

fn trim_before(
    before: u64,
    sink: &mut Sink,
    published: &watch::Sender<Published>,
    cleanup: &Cleanup,
) -> io::Result<TrimResult> {
    let (cut, boundary, mut pos, seek) = {
        let state = published.borrow();
        if before <= state.first_id {
            return Ok(TrimResult::Trimmed(state.first_id));
        }
        if before > state.head {
            return Ok(TrimResult::BeyondHead(state.head));
        }
        let cut = state.segment_at(before);
        let segment = &state.segments[cut];
        let boundary = Boundary {
            segment: segment.number,
            base_id: segment.base_id,
            first_id: before,
        };
        let (pos, skip) = state.seek_start(before);
        let seek = (skip != 0).then(|| (state.locate(pos).unwrap(), skip));
        (cut, boundary, pos, seek)
    };
    if let Some(((number, local, available), skip)) = seek {
        let file = File::open(segments::path(&cleanup.root, number))?;
        let next = walk(
            &file,
            &mut [0; WALK_BUFFER],
            local,
            local + available,
            skip,
            |_| {},
        )?;
        pos += next - local;
    }
    sink.retention.advance(boundary)?;
    let mut retired = Vec::with_capacity(cut);
    published.send_modify(|state| {
        state.first_id = before;
        state.first_byte = pos;
        retired.extend(state.segments.drain(..cut));
    });
    if !retired.is_empty() && cleanup.retired.send(retired).is_err() {
        eprintln!("cleanup worker stopped, obsolete files will be retried at restart");
    }
    Ok(TrimResult::Trimmed(before))
}

struct Cleanup {
    root: Arc<Path>,
    retired: std_mpsc::Sender<Vec<Segment>>,
}

impl Cleanup {
    fn start(root: Arc<Path>, mut pending: Vec<usize>) -> io::Result<(Self, JoinHandle<()>)> {
        let (retired, rx) = std_mpsc::channel::<Vec<Segment>>();
        let worker = Self {
            root: root.clone(),
            retired,
        };
        let handle = std::thread::Builder::new()
            .name("cleanup".into())
            .spawn(move || {
                loop {
                    pending.retain(|&number| {
                        let file = segments::path(&root, number);
                        match segments::remove_if_present(&file) {
                            Ok(()) => false,
                            Err(e) => {
                                eprintln!("cleanup failed for {}: {e}, retrying", file.display());
                                true
                            }
                        }
                    });
                    let batch = if pending.is_empty() {
                        let Ok(batch) = rx.recv() else { break };
                        batch
                    } else {
                        match rx.recv_timeout(CLEANUP_RETRY) {
                            Ok(batch) => batch,
                            Err(std_mpsc::RecvTimeoutError::Timeout) => continue,
                            Err(_) => break,
                        }
                    };
                    pending.extend(batch.into_iter().map(|s| s.number));
                }
            })?;
        Ok((worker, handle))
    }
}
