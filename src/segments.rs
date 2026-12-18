#[path = "retention.rs"]
mod retention;
pub use retention::{Boundary, Retention};

#[cfg(unix)]
pub(crate) use std::os::unix::fs::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread::JoinHandle,
};

// Data bytes per file, before the two segment slots. See docs/architecture.md#storage-and-recovery.
pub const CAPACITY: u64 = 64 << 20;
const PAGE: u64 = 4096;
const ZERO_FILL_CHUNK: usize = 1 << 20;
const CRC_BUFFER: usize = 64 * 1024;

const _: () = {
    assert!(CAPACITY.is_multiple_of(ZERO_FILL_CHUNK as u64));
    assert!(ZERO_FILL_CHUNK as u64 >= 2 * PAGE);
};

#[cfg(windows)]
pub(crate) trait FileExt {
    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()>;
    fn write_all_at(&self, buf: &[u8], pos: u64) -> io::Result<()>;
}

#[cfg(windows)]
impl FileExt for File {
    fn read_exact_at(&self, mut buf: &mut [u8], mut pos: u64) -> io::Result<()> {
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            let n = self.seek_read(buf, pos)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            pos += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    fn write_all_at(&self, mut buf: &[u8], mut pos: u64) -> io::Result<()> {
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            let n = self.seek_write(buf, pos)?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            pos += n as u64;
            buf = &buf[n..];
        }
        Ok(())
    }
}

pub fn path(root: &Path, number: usize) -> PathBuf {
    root.join(format!("{number:016}.seg"))
}

pub(crate) fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub struct Sink {
    file: File,
    pub lock: Arc<File>,
    pub retention: Retention,
    spare: mpsc::Receiver<io::Result<File>>,
    end: u64,
    generation: u64,
}

struct Builder {
    root: PathBuf,
    #[cfg(unix)]
    dir: Arc<File>,
    number: usize,
    ready: Option<File>,
}

// Windows flushes the files but has no equivalent directory sync here.
#[cfg(unix)]
fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()
}

impl Builder {
    fn prepare(&mut self) -> io::Result<File> {
        if let Some(file) = self.ready.take() {
            return Ok(file);
        }
        // Even full segments must fit in the logical byte address space.
        if self.number as u64 >= u64::MAX / CAPACITY {
            return Err(io::Error::other("log address space exhausted"));
        }
        let tmp = self.root.join(".linerate-preparing");
        let f = File::create_new(&tmp)?;
        static ZEROS: [u8; ZERO_FILL_CHUNK] = [0; ZERO_FILL_CHUNK];
        for offset in (0..CAPACITY).step_by(ZEROS.len()) {
            f.write_all_at(&ZEROS, offset)?;
        }
        f.write_all_at(&ZEROS[..2 * PAGE as usize], CAPACITY)?;
        f.sync_data()?;
        fs::rename(tmp, path(&self.root, self.number))?;
        #[cfg(unix)]
        self.dir.sync_all()?;
        self.number += 1;
        Ok(f)
    }

    fn background(mut self, tx: mpsc::SyncSender<io::Result<File>>) -> io::Result<JoinHandle<()>> {
        // The worker holds exactly one spare until the append thread takes it.
        std::thread::Builder::new()
            .name("prepare".into())
            .spawn(move || {
                loop {
                    let next = self.prepare();
                    let failed = next.is_err();
                    if tx.send(next).is_err() || failed {
                        break;
                    }
                }
            })
    }
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "inconsistent segment or wrong segment size",
    )
}

// Each group replaces the older segment slot. The other stays intact
// until the new frames and slot have synced together.
fn encode_slot(generation: u64, start: u64, bytes: &[u8]) -> [u8; 32] {
    let mut slot = [0; 32];
    slot[..8].copy_from_slice(&generation.to_le_bytes());
    slot[8..16].copy_from_slice(&start.to_le_bytes());
    slot[16..24].copy_from_slice(&(start + bytes.len() as u64).to_le_bytes());
    slot[24..28].copy_from_slice(&crc32fast::hash(bytes).to_le_bytes());
    let checksum = crc32fast::hash(&slot[..28]);
    slot[28..].copy_from_slice(&checksum.to_le_bytes());
    slot
}

fn recover(file: &File) -> io::Result<(u64, u64)> {
    if file.metadata()?.len() != CAPACITY + 2 * PAGE {
        return Err(invalid());
    }
    let mut slots = [(0, 0, 0); 2];
    for slot in 0..2 {
        let mut m = [0; 32];
        file.read_exact_at(&mut m, CAPACITY + slot * PAGE)?;
        if m == [0; 32] {
            continue;
        }
        let generation = u64::from_le_bytes(m[..8].try_into().unwrap());
        let start = u64::from_le_bytes(m[8..16].try_into().unwrap());
        let end = u64::from_le_bytes(m[16..24].try_into().unwrap());
        if generation == 0
            || generation % 2 != slot
            || start >= end
            || end > CAPACITY
            || crc32fast::hash(&m[..28]).to_le_bytes() != m[28..]
        {
            return Err(invalid());
        }
        // A previous run may have used a much larger group target.
        let mut crc = crc32fast::Hasher::new();
        let mut buf = [0; CRC_BUFFER];
        let mut pos = start;
        while pos < end {
            let n = (end - pos).min(buf.len() as u64) as usize;
            file.read_exact_at(&mut buf[..n], pos)?;
            crc.update(&buf[..n]);
            pos += n as u64;
        }
        if crc.finalize().to_le_bytes() != m[24..28] {
            return Err(invalid());
        }
        slots[slot as usize] = (generation, start, end);
    }
    slots.sort_unstable();
    let [(prev, _, previous_end), (generation, start, end)] = slots;
    if generation != 0 && (generation != prev + 1 || start != previous_end) {
        return Err(invalid());
    }
    Ok((generation, end))
}

impl Sink {
    pub fn open(
        root: &Path,
        mut visit: impl FnMut(Boundary, &File, u64) -> io::Result<()>,
    ) -> io::Result<(Self, Vec<usize>, JoinHandle<()>)> {
        if !root.exists() {
            fs::create_dir(root)?;
        }
        #[cfg(unix)]
        let lock = File::open(root)?;
        #[cfg(windows)]
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".linerate-lock"))?;
        lock.try_lock()?;
        let lock = Arc::new(lock);
        #[cfg(unix)]
        sync_parent(root)?;
        let mut numbers = Vec::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            #[cfg(windows)]
            if name == ".linerate-lock" {
                continue;
            }
            if name == ".linerate-preparing" {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(invalid());
            }
            if name == "retention" {
                continue;
            }
            let n = name
                .to_str()
                .and_then(|s| s.strip_suffix(".seg"))
                .and_then(|s| s.parse().ok())
                .ok_or_else(invalid)?;
            if entry.path() != path(root, n) {
                return Err(invalid());
            }
            numbers.push(n);
        }
        numbers.sort_unstable();
        let fresh = numbers.is_empty();
        let (retention, boundary) = Retention::open(root, fresh)?;
        // Only the suffix anchored by the durable boundary must be consecutive.
        let split = numbers.partition_point(|&n| n < boundary.segment);
        let obsolete = numbers.drain(..split).collect();
        if !fresh && numbers.is_empty() {
            return Err(invalid());
        }
        let mut builder = Builder {
            root: root.to_owned(),
            #[cfg(unix)]
            dir: lock.clone(),
            number: boundary.segment,
            ready: None,
        };
        let mut current = None;
        let (mut generation, mut end) = (0, 0);
        let mut files = numbers.into_iter().peekable();
        while let Some(n) = files.next() {
            if n != builder.number || n as u64 >= u64::MAX / CAPACITY {
                return Err(invalid());
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path(root, n))?;
            let stamp = recover(&file)?;
            file.sync_data()?;
            // A crash between taking the spare and committing its first
            // group can leave both an empty active file and an empty spare.
            let empty = stamp.1 == 0;
            let spare = current.is_some() && empty && files.peek().is_none();
            if current.is_some() && end == 0 && !spare {
                return Err(invalid());
            }
            if spare {
                builder.ready = Some(file);
            } else {
                (generation, end) = stamp;
                visit(boundary, &file, end)?;
                current = Some(file);
            }
            builder.number += 1;
        }
        // An interrupted preparation never entered the published sequence.
        remove_if_present(&root.join(".linerate-preparing"))?;
        #[cfg(unix)]
        lock.sync_all()?;
        let file = match current {
            Some(file) => file,
            None => {
                let first = builder.prepare()?;
                visit(boundary, &first, 0)?;
                first
            }
        };
        let (tx, spare) = mpsc::sync_channel(0);
        let sink = Self {
            file,
            lock,
            retention,
            spare,
            end,
            generation,
        };
        Ok((sink, obsolete, builder.background(tx)?))
    }

    pub fn commit(&mut self, bytes: &[u8]) -> io::Result<bool> {
        if bytes.len() as u64 > CAPACITY {
            return Err(io::Error::other("group larger than segment"));
        }
        let rolled = self.end + bytes.len() as u64 > CAPACITY;
        if rolled {
            self.file = self.spare.recv().map_err(io::Error::other)??;
            self.end = 0;
            self.generation = 0;
        }
        let generation = self.generation + 1;
        let slot = encode_slot(generation, self.end, bytes);
        self.file.write_all_at(bytes, self.end)?;
        self.file
            .write_all_at(&slot, CAPACITY + (generation % 2) * PAGE)?;
        self.file.sync_data()?;
        self.end += bytes.len() as u64;
        self.generation = generation;
        Ok(rolled)
    }
}
