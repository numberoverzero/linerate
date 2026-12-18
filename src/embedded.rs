//! Direct access to one exclusively owned log. No listener or private runtime.
//!
//! Use a Tokio runtime for asynchronous operations. Open and close perform
//! blocking filesystem and worker operations. Handles borrow the owner so
//! closing it cannot race a reader or a writer.

use crate::{
    Record,
    log::{self, Input, MAX_RUN, Published, TrimResult},
    memory, replay,
    ring::Ring,
    validate_payload, validate_watermark,
};
use bytes::BytesMut;
use std::{io, path::Path, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};

/// An exclusively locked directory, its published state and its workers.
pub struct Log {
    inner: Option<(log::Log, log::Workers)>,
    replay: Arc<replay::Pool>,
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "log worker stopped")
}

impl Log {
    /// Create or recover a log with a live window of `window_mib` MiB
    /// and up to `replay_slots` concurrent disk readers.
    /// Both values must be positive. The parent directory must exist.
    pub fn open(
        path: impl AsRef<Path>,
        window_mib: usize,
        replay_slots: usize,
    ) -> io::Result<Self> {
        let path = std::path::absolute(path)?;
        // Local copies never hold page references outside the publication guard.
        let ring = Ring::new(window_mib, 0)?;
        let replay = replay::Pool::new(replay_slots)?;
        let group = memory::buffer(log::GROUP_BUFFER)?;
        let inner = log::open(&path, ring, group, |_| {})?;
        Ok(Self {
            inner: Some(inner),
            replay,
        })
    }

    fn state(&self) -> &log::Log {
        &self.inner.as_ref().unwrap().0
    }

    fn check(&self) -> io::Result<()> {
        if self.state().input.is_closed() {
            return Err(stopped());
        }
        Ok(())
    }

    /// The next ID to assign, after publication.
    pub fn head(&self) -> io::Result<u64> {
        self.check()?;
        Ok(self.state().published.borrow().head)
    }

    /// The first readable ID.
    pub fn first(&self) -> io::Result<u64> {
        self.check()?;
        Ok(self.state().published.borrow().first_id)
    }

    /// Persist a new lower bound in append queue order. Idempotent.
    pub async fn trim_before(&self, before: u64) -> io::Result<u64> {
        let (reply, result) = oneshot::channel();
        self.state()
            .input
            .send(Input::Trim { before, reply })
            .await
            .map_err(|_| stopped())?;
        match result.await.map_err(|_| stopped())? {
            TrimResult::Trimmed(id) => Ok(id),
            TrimResult::BeyondHead(head) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("trim offset {before} exceeds head {head}"),
            )),
        }
    }

    /// Create an independent buffered writer.
    pub fn writer(&self) -> Writer<'_> {
        let (done, completed) = watch::channel(0);
        Writer {
            input: &self.state().input,
            buf: BytesMut::new(),
            done,
            replies: Some(Confirmations {
                input: &self.state().input,
                completed,
            }),
            last: None,
        }
    }

    fn acquire(&self) -> Option<replay::Replay> {
        self.replay.take(self.state().root.clone())
    }

    /// Clamp an ID to the available range. Use [`crate::HEAD`] to follow.
    pub async fn reader(&self, offset: u64) -> io::Result<Reader<'_>> {
        self.check()?;
        let mut published = self.state().published.clone();
        let (next, pos, _) = replay::seek(&mut published, offset, || self.acquire())
            .await?
            .ok_or(io::ErrorKind::WouldBlock)?;
        Ok(Reader {
            log: self,
            published,
            next,
            pos,
            buf: memory::buffer(replay::BUFFER)?,
            start: 0,
            end: 0,
        })
    }

    /// Drain admitted work, join workers and release the lock. Drop also
    /// drains, but only an explicit close reports a worker's final error.
    pub fn close(mut self) -> io::Result<()> {
        self.shutdown()
    }

    fn shutdown(&mut self) -> io::Result<()> {
        if let Some((state, workers)) = self.inner.take() {
            drop(state);
            workers.join(|_| {})?;
        }
        Ok(())
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Buffered producer. Call [`Writer::close`] to commit the last partial run.
/// Dropping a writer discards any records still in its private buffer.
#[must_use]
pub struct Writer<'a> {
    input: &'a mpsc::Sender<Input>,
    buf: BytesMut,
    done: watch::Sender<u64>,
    replies: Option<Confirmations<'a>>,
    last: Option<u64>,
}

impl<'a> Writer<'a> {
    /// Buffer a record, admitting the preceding run first if necessary.
    pub async fn write(&mut self, payload: &[u8]) -> io::Result<()> {
        validate_payload(payload)?;
        if self.input.is_closed() {
            return Err(stopped());
        }
        if self.buf.len() + 2 + payload.len() > MAX_RUN {
            self.flush().await?;
        }
        self.buf
            .extend_from_slice(&(payload.len() as u16).to_le_bytes());
        self.buf.extend_from_slice(payload);
        Ok(())
    }

    /// Transfer the buffered run to the append queue, without waiting for sync.
    pub async fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            // Reserve first so cancellation cannot discard a pending run.
            let permit = self.input.reserve().await.map_err(|_| stopped())?;
            permit.send(Input::Records(self.buf.split().freeze()));
        }
        Ok(())
    }

    /// Flush and request a cumulative confirmation. Marks must increase.
    pub async fn notify(&mut self, watermark: u64) -> io::Result<()> {
        validate_watermark(self.last, watermark)?;
        self.flush().await?;
        self.input
            .send(Input::Notify(self.done.clone(), watermark))
            .await
            .map_err(|_| stopped())?;
        self.last = Some(watermark);
        Ok(())
    }

    /// Take the receiver for a separate task. Can only be called once.
    pub fn take_confirmations(&mut self) -> io::Result<Confirmations<'a>> {
        self.replies.take().ok_or_else(already_taken)
    }

    /// Wait for a cumulative confirmation on an unsplit writer.
    pub async fn recv_confirmation(&mut self) -> io::Result<u64> {
        self.replies
            .as_mut()
            .ok_or_else(already_taken)?
            .recv_confirmation()
            .await
    }

    /// Wait for publication of all preceding writes without consuming a watermark.
    pub async fn sync(&mut self) -> io::Result<()> {
        self.flush().await?;
        let (done, mut completed) = watch::channel(0);
        self.input
            .send(Input::Notify(done, 0))
            .await
            .map_err(|_| stopped())?;
        completed.changed().await.map_err(|_| stopped())
    }

    /// Flush and sync this writer, leaving the owning log open.
    pub async fn close(mut self) -> io::Result<()> {
        self.sync().await
    }
}

fn already_taken() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "confirmations already taken")
}

/// Receives completions independently of the producing task.
pub struct Confirmations<'a> {
    input: &'a mpsc::Sender<Input>,
    completed: watch::Receiver<u64>,
}

impl Confirmations<'_> {
    /// Return the highest newly confirmed watermark. Replies may coalesce.
    pub async fn recv_confirmation(&mut self) -> io::Result<u64> {
        tokio::select! {
            biased;
            changed = self.completed.changed() => {
                changed.map_err(|_| stopped())?;
                Ok(*self.completed.borrow_and_update())
            }
            _ = self.input.closed() => Err(stopped()),
        }
    }
}

/// A pull reader with its own reusable frame buffer. A paused reader holds
/// neither live ring pages nor a replay permit.
pub struct Reader<'a> {
    log: &'a Log,
    published: watch::Receiver<Published>,
    next: u64,
    pos: u64,
    buf: Vec<u8>,
    start: usize,
    end: usize,
}

impl Reader<'_> {
    pub fn next_offset(&self) -> u64 {
        self.next
    }

    // Keep a partial header or payload across window changes and cancellation.
    async fn require(&mut self, n: usize) -> io::Result<()> {
        while self.end - self.start < n {
            if self.start + n > self.buf.len() {
                self.buf.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
            }
            let dst = &mut self.buf[self.end..];
            let range = {
                let state = self.published.borrow_and_update();
                if self.next < state.first_id {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                if self.pos == state.end {
                    None
                } else if self.pos < state.floor {
                    Some(state.locate(self.pos).ok_or(io::ErrorKind::InvalidData)?)
                } else {
                    let len = (state.end - self.pos).min(dst.len() as u64) as usize;
                    state.ring.copy_into(self.pos, &mut dst[..len]);
                    self.pos += len as u64;
                    self.end += len;
                    continue;
                }
            };
            if let Some(range) = range {
                let replay = self.log.acquire().ok_or(io::ErrorKind::WouldBlock)?;
                let len = replay
                    .copy_into(&mut self.published, self.pos, range, dst)
                    .await?;
                self.pos += len as u64;
                self.end += len;
            } else {
                self.published.changed().await.map_err(|_| stopped())?;
            }
        }
        Ok(())
    }

    /// Wait for one durable record. An overtaking trim aborts the reader.
    /// A busy replay pool returns WouldBlock and the same read may be retried.
    pub async fn next(&mut self) -> io::Result<Record<'_>> {
        self.log.check()?;
        if self.next < self.published.borrow().first_id {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        self.require(2).await?;
        let len = u16::from_le_bytes([self.buf[self.start], self.buf[self.start + 1]]) as usize;
        if !(1..=crate::MAX_PAYLOAD).contains(&len) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.require(2 + len).await?;
        let id = self.next;
        self.next += 1;
        self.start += len + 2;
        Ok(Record {
            id,
            payload: &self.buf[self.start - len..self.start],
        })
    }
}

#[tokio::test]
async fn every_live_offset_opens_with_replay_exhausted() -> io::Result<()> {
    async fn check_window(log: &Log, first: u64, records: &[Vec<u8>]) -> io::Result<()> {
        let historical = log.reader(first - 1).await;
        assert!(matches!(historical, Err(e) if e.kind() == io::ErrorKind::WouldBlock));
        for (id, payload) in (first..).zip(records) {
            let mut reader = log.reader(id).await?;
            let record =
                tokio::time::timeout(std::time::Duration::from_secs(5), reader.next()).await??;
            assert_eq!(record.id, id);
            assert!(record.payload == payload, "payload mismatch at {id}");
        }
        assert_eq!(log.reader(crate::HEAD).await?.next_offset(), log.head()?);
        Ok(())
    }

    let path = std::env::temp_dir().join(format!("linerate-live-{}", std::process::id()));
    std::fs::create_dir(&path)?;
    let log = Log::open(&path, 1, 1)?;
    let mut writer = log.writer();
    writer.write(b"history").await?;
    writer.close().await?;
    log.close()?;

    // Restart mid-stride. The first sparse entry points to a disk-only frame.
    let log = Log::open(&path, 1, 1)?;
    let slot = log.acquire().unwrap();
    let mut writer = log.writer();
    // Fill exactly 1 MiB with 15 maximum-size frames and 128 smaller ones.
    let mut records: Vec<_> = (1..=143u8)
        .map(|id| vec![id; if id <= 15 { crate::MAX_PAYLOAD } else { 510 }])
        .collect();
    for _ in 0..2 {
        let first = log.head()?;
        for payload in &records {
            writer.write(payload).await?;
        }
        writer.sync().await?;
        check_window(&log, first, &records).await?;
    }

    // Move the floor partway through the oldest frame.
    let oldest = log.head()? - records.len() as u64;
    writer.write(b"tail").await?;
    writer.close().await?;
    records.push(b"tail".to_vec());
    check_window(&log, oldest + 1, &records[1..]).await?;
    drop(slot);
    assert!(log.reader(oldest).await?.next().await?.payload == records[0]);
    log.close()?;
    std::fs::remove_dir_all(path)
}
