use super::{CAPACITY, FileExt, PAGE};
use std::{
    fs::{File, OpenOptions},
    io::{self, ErrorKind},
    path::Path,
};

#[derive(Clone, Copy, Default)]
pub struct Boundary {
    pub segment: usize,
    pub base_id: u64,
    pub first_id: u64,
}

pub struct Retention {
    file: File,
    generation: u64,
}

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "inconsistent retention metadata")
}

fn encode(generation: u64, b: Boundary) -> [u8; 36] {
    let mut bytes = [0; 36];
    bytes[..8].copy_from_slice(&generation.to_le_bytes());
    bytes[8..16].copy_from_slice(&(b.segment as u64).to_le_bytes());
    bytes[16..24].copy_from_slice(&b.base_id.to_le_bytes());
    bytes[24..32].copy_from_slice(&b.first_id.to_le_bytes());
    let crc = crc32fast::hash(&bytes[..32]);
    bytes[32..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn read_slot(file: &File, slot: u64) -> io::Result<(u64, Boundary)> {
    let mut bytes = [0; 36];
    file.read_exact_at(&mut bytes, slot * PAGE)?;
    let word = |i: usize| u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap());
    let generation = word(0);
    let b = Boundary {
        segment: word(8).try_into().map_err(|_| invalid())?,
        base_id: word(16),
        first_id: word(24),
    };
    if generation % 2 != slot
        || crc32fast::hash(&bytes[..32]).to_le_bytes() != bytes[32..]
        || b.base_id > b.first_id
        || b.segment as u64 > b.base_id
        // A frame occupies at least three bytes, including its length.
        || b.base_id > (b.segment as u64).saturating_mul(CAPACITY / 3)
        || b.first_id - b.base_id > CAPACITY / 3
        || b.first_id == u64::MAX
    {
        return Err(invalid());
    }
    Ok((generation, b))
}

impl Retention {
    pub fn open(root: &Path, fresh: bool) -> io::Result<(Self, Boundary)> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(fresh)
            .open(root.join("retention"))
            .map_err(|e| {
                if !fresh && e.kind() == ErrorKind::NotFound {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        "missing retention file in populated log",
                    )
                } else {
                    e
                }
            })?;
        if fresh {
            // Initialize both slots. Losing either must never resurrect older records.
            file.set_len(2 * PAGE)?;
            file.write_all_at(&encode(0, Boundary::default()), 0)?;
            file.write_all_at(&encode(1, Boundary::default()), PAGE)?;
        }
        if file.metadata()?.len() != 2 * PAGE {
            return Err(invalid());
        }
        let mut slots = [read_slot(&file, 0)?, read_slot(&file, 1)?];
        slots.sort_unstable_by_key(|s| s.0);
        let [(old_gen, old), (generation, boundary)] = slots;
        if old_gen.checked_add(1) != Some(generation)
            || (old_gen == 0 && (old.first_id != 0 || boundary.first_id != 0))
            || (old_gen != 0 && old.first_id >= boundary.first_id)
            || old.segment > boundary.segment
            || (old.segment == boundary.segment && old.base_id != boundary.base_id)
            || (old.segment < boundary.segment
                && (old.base_id >= boundary.base_id || old.first_id > boundary.base_id))
        {
            return Err(invalid());
        }
        file.sync_all()?;
        Ok((Self { file, generation }, boundary))
    }

    pub fn advance(&mut self, boundary: Boundary) -> io::Result<()> {
        let next = self.generation.checked_add(1).ok_or_else(invalid)?;
        self.file
            .write_all_at(&encode(next, boundary), (next % 2) * PAGE)?;
        self.file.sync_data()?;
        self.generation = next;
        Ok(())
    }
}
