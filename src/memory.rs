use std::io;

pub fn buffer(bytes: usize) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    data.try_reserve_exact(bytes)?;
    // Force private writable pages now, even if this buffer is cleared before first use.
    data.resize(bytes, 0xa5);
    std::hint::black_box(&data);
    Ok(data)
}

pub fn buffers<T: From<Vec<u8>>>(count: usize, size: usize) -> io::Result<Vec<T>> {
    let mut items = Vec::new();
    items.try_reserve_exact(count)?;
    for _ in 0..count {
        items.push(buffer(size)?.into());
    }
    Ok(items)
}
