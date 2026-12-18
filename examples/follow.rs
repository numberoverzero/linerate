use linerate::{Confirmation, HEAD, Reader, Writer};

const ADDR: &str = "127.0.0.1:7410";

fn main() -> std::io::Result<()> {
    let mut reader = Reader::connect(ADDR, HEAD)?;
    let mut writer = Writer::connect(ADDR)?;

    writer.write(b"hello")?;
    writer.notify(41)?;
    writer.write(b"world!")?;
    writer.notify(300)?;

    // The first reply can already cover both requests.
    loop {
        match writer.recv_confirmation()? {
            Confirmation::Written(w) if w < 300 => continue,
            Confirmation::Written(_) => break,
            Confirmation::Goodbye(n) => {
                return Err(std::io::Error::other(format!(
                    "server shut down after syncing {n} of 2 records"
                )));
            }
        }
    }

    read_one(&mut reader)?;
    let checkpoint = reader.next_offset();
    drop(reader);

    println!("resume at {checkpoint}");
    let mut resumed = Reader::connect(ADDR, checkpoint)?;
    let actual = resumed.next_offset();
    if actual != checkpoint {
        return Err(std::io::Error::other(format!(
            "requested ID {checkpoint}, server offered {actual}"
        )));
    }
    read_one(&mut resumed)
}

fn read_one(reader: &mut Reader) -> std::io::Result<()> {
    let record = reader.next()?;
    let text = String::from_utf8_lossy(record.payload);
    println!("read {} {text}", record.id);
    Ok(())
}
