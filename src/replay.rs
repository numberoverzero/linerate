use crate::{
    log::{self, Published},
    memory,
    segments::{self, FileExt},
    transport::Output,
};
use std::{
    fs::File,
    io,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, spawn_blocking},
};

pub const BUFFER: usize = 256 * 1024;

pub struct Pool {
    free: Mutex<Vec<Vec<u8>>>,
    slots: Arc<Semaphore>,
}

impl Pool {
    pub fn new(slots: usize) -> io::Result<Arc<Self>> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&slots) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid replay slot count",
            ));
        }
        Ok(Arc::new(Self {
            free: Mutex::new(memory::buffers(slots * 2, BUFFER)?),
            slots: Arc::new(Semaphore::new(slots)),
        }))
    }

    pub fn take(self: &Arc<Self>, root: Arc<Path>) -> Option<Replay> {
        let permit = Arc::new(self.slots.clone().try_acquire_owned().ok()?);
        let mut free = self.free.lock().unwrap();
        let mut buffer = || Buffer {
            data: free.pop().unwrap(),
            pool: self.clone(),
            _permit: permit.clone(),
        };
        Some(Replay {
            file: None,
            root,
            reading: buffer(),
            spare: Some(buffer()),
        })
    }
}

// Both buffers must be back before the slot can be reused. A blocking read
// can outlive its socket task, including when the peer disconnects.
struct Buffer {
    data: Vec<u8>,
    pool: Arc<Pool>,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl Drop for Buffer {
    fn drop(&mut self) {
        self.pool
            .free
            .lock()
            .unwrap()
            .push(std::mem::take(&mut self.data));
    }
}

pub struct Replay {
    file: Option<(usize, File)>,
    root: Arc<Path>,
    reading: Buffer,
    spare: Option<Buffer>,
}

// Only historical starts need a permit. Keep it for delivery.
// None means the caller should report a busy log.
pub async fn seek(
    published: &mut watch::Receiver<Published>,
    requested: u64,
    acquire: impl Fn() -> Option<Replay>,
) -> io::Result<Option<(u64, u64, Option<Replay>)>> {
    let result = loop {
        let (id, base, skip, range) = {
            let state = published.borrow();
            let id = requested.clamp(state.first_id, state.head);
            let (base, skip) = state.seek_start(id);
            if base >= state.floor {
                break (id, base, None);
            }
            let range = state.locate(base).ok_or(io::ErrorKind::InvalidData)?;
            (id, base, skip, range)
        };
        let Some(source) = acquire() else {
            return Ok(None);
        };
        // A trim can retire the file during a seek. Only the opening can
        // choose a newer ID, and it must report that choice to the reader.
        let seek = tokio::select! {
            result = source.seek(range, base, skip) => result,
            Ok(_) = published.wait_for(|state| id < state.first_id) => continue,
        };
        if id < published.borrow().first_id {
            continue;
        }
        let (source, pos) = seek?;
        break (id, pos, Some(source));
    };
    Ok(Some(result))
}

impl Replay {
    fn open(&mut self, number: usize) -> io::Result<(&File, &mut [u8])> {
        if self.file.as_ref().is_none_or(|(n, _)| *n != number) {
            self.file = Some((number, File::open(segments::path(&self.root, number))?));
        }
        Ok((&self.file.as_ref().unwrap().1, &mut self.reading.data))
    }

    async fn seek(
        mut self,
        (number, local, available): (usize, u64, u64),
        base: u64,
        skip: u64,
    ) -> io::Result<(Self, u64)> {
        if skip == 0 {
            return Ok((self, base));
        }
        // A sparse index entry and its target always share a segment.
        spawn_blocking(move || {
            let (file, buf) = self.open(number)?;
            let next = log::walk(file, buf, local, local + available, skip, |_| {})?;
            Ok((self, base + (next - local)))
        })
        .await?
    }

    fn fill(&mut self, (number, local, available): (usize, u64, u64)) -> io::Result<usize> {
        let (file, buf) = self.open(number)?;
        let len = BUFFER.min(available as usize);
        file.read_exact_at(&mut buf[..len], local)?;
        Ok(len)
    }

    fn read(mut self, range: (usize, u64, u64)) -> JoinHandle<(Self, io::Result<usize>)> {
        spawn_blocking(move || {
            let n = self.fill(range);
            (self, n)
        })
    }

    // Local pulls have no socket to drain. Return the permit after this
    // single read, so an idle caller cannot hold a replay slot.
    pub async fn copy_into(
        self,
        published: &mut watch::Receiver<Published>,
        pos: u64,
        (number, local, available): (usize, u64, u64),
        dst: &mut [u8],
    ) -> io::Result<usize> {
        let range = (number, local, available.min(dst.len() as u64));
        let (source, len) = until_trim(published, pos, self.read(range)).await?;
        let n = len?;
        dst[..n].copy_from_slice(&source.reading.data[..n]);
        Ok(n)
    }

    pub async fn deliver(
        mut self,
        socket: &impl Output,
        published: &mut watch::Receiver<Published>,
        mut pos: u64,
    ) -> io::Result<u64> {
        let mut sending = self.spare.take().unwrap();
        let Some(first) = history(published, pos) else {
            return Ok(pos);
        };
        let mut pending = self.read(first);
        loop {
            let (mut source, len) = until_trim(published, pos, pending).await?;
            let len = len?;
            std::mem::swap(&mut source.reading, &mut sending);
            // Fill the other buffer while the socket drains this one, including across files.
            let next = pos + len as u64;
            let range = history(published, next);
            let send = async {
                let mut bytes = &sending.data[..len];
                while !bytes.is_empty() {
                    until_trim(published, pos, socket.writable()).await?;
                    match socket.try_write(bytes) {
                        Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                        Ok(n) => {
                            bytes = &bytes[n..];
                            pos += n as u64;
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
                Ok::<_, io::Error>(())
            };
            if let Some(range) = range {
                pending = source.read(range);
                send.await?;
            } else {
                send.await?;
                // A slow send may have let the window pass us again. Keep the slot.
                let Some(range) = history(published, pos) else {
                    return Ok(pos);
                };
                pending = source.read(range);
            }
        }
    }
}

fn history(published: &watch::Receiver<Published>, pos: u64) -> Option<(usize, u64, u64)> {
    let state = published.borrow();
    if pos < state.first_byte || pos >= state.floor {
        return None;
    }
    state.locate(pos)
}

// A socket or disk read can stay blocked indefinitely. Check the horizon
// again if the operation and a trim both became ready before this poll.
pub async fn until_trim<T, E: Into<io::Error>>(
    published: &mut watch::Receiver<Published>,
    pos: u64,
    op: impl Future<Output = Result<T, E>>,
) -> io::Result<T> {
    let result = tokio::select! {
        biased;
        ready = op => Some(ready),
        Ok(_) = published.wait_for(|state| pos < state.first_byte) => None,
    };
    match result {
        Some(ready) if pos >= published.borrow().first_byte => ready.map_err(Into::into),
        _ => Err(io::ErrorKind::ConnectionAborted.into()),
    }
}
