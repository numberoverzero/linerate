use crate::{memory, transport::Output};
use std::{
    io::{self, IoSlice},
    sync::Arc,
};

const PAGE: usize = 64 * 1024;
const VECTORS: usize = 16;
pub const SEND_BYTES: usize = PAGE * VECTORS;

// Every whole MiB requested with --window-mib must map to whole pages.
const _: () = assert!((1_usize << 20).is_multiple_of(PAGE));

type Page = Arc<Vec<u8>>;

pub struct Ring {
    pages: Vec<Page>,
    spare: Vec<Page>,
}

// A snapshot only lives for one synchronous socket attempt. Never hold one across await.
pub struct View {
    pages: [Option<Page>; VECTORS],
    skip: usize,
    len: usize,
}

impl Ring {
    pub fn new(mib: usize, workers: usize) -> io::Result<Self> {
        let bytes = mib.checked_mul(1 << 20).filter(|&n| n > 0).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid live window size")
        })?;
        Ok(Self {
            pages: memory::buffers(bytes / PAGE, PAGE)?,
            spare: memory::buffers(workers * VECTORS, PAGE)?,
        })
    }

    pub fn capacity(&self) -> u64 {
        (self.pages.len() * PAGE) as u64
    }

    fn page(&self, pos: u64) -> usize {
        (pos / PAGE as u64 % self.pages.len() as u64) as usize
    }

    // A local reader copies directly under the publication read guard. It
    // cannot pin a page after that guard drops, even on arbitrary host threads.
    pub fn copy_into(&self, mut pos: u64, mut dst: &mut [u8]) {
        while !dst.is_empty() {
            let page = &self.pages[self.page(pos)];
            let start = pos as usize % PAGE;
            let n = dst.len().min(PAGE - start);
            dst[..n].copy_from_slice(&page[start..start + n]);
            pos += n as u64;
            dst = &mut dst[n..];
        }
    }

    pub fn publish(&mut self, mut pos: u64, mut data: &[u8]) {
        while !data.is_empty() {
            let i = self.page(pos);
            let start = pos as usize % PAGE;
            let n = (PAGE - start).min(data.len());
            let page = &mut self.pages[i];
            let writable = if let Some(bytes) = Arc::get_mut(page) {
                bytes
            } else {
                // Each worker pins at most VECTORS pages. If this page is
                // pinned, at least one spare must be free.
                let spare = self
                    .spare
                    .iter_mut()
                    .find(|p| Arc::strong_count(p) == 1)
                    .unwrap();
                std::mem::swap(page, spare);
                let bytes = Arc::get_mut(page).unwrap();
                if n < PAGE {
                    bytes.copy_from_slice(spare);
                }
                bytes
            };
            writable[start..start + n].copy_from_slice(&data[..n]);
            pos += n as u64;
            data = &data[n..];
        }
    }

    pub fn view(&self, pos: u64, end: u64) -> View {
        let skip = pos as usize % PAGE;
        let len = (end - pos).min((SEND_BYTES - skip) as u64) as usize;
        let first = self.page(pos);
        let count = (skip + len).div_ceil(PAGE);
        View {
            pages: std::array::from_fn(|i| {
                (i < count).then(|| self.pages[(first + i) % self.pages.len()].clone())
            }),
            skip,
            len,
        }
    }
}

impl View {
    pub fn send(self, socket: &impl Output) -> io::Result<usize> {
        let mut slices = [IoSlice::new(&[]); VECTORS];
        let mut left = self.len;
        let mut start = self.skip;
        let mut count = 0;
        for page in self.pages.iter().map_while(Option::as_ref) {
            let n = left.min(PAGE - start);
            slices[count] = IoSlice::new(&page[start..start + n]);
            left -= n;
            count += 1;
            start = 0;
        }
        if count == 1 {
            socket.try_write(&slices[0])
        } else {
            socket.try_write_vectored(&slices[..count])
        }
    }
}
