mod common;

use common::start;
#[cfg(unix)]
use common::{Server, launch};
use linerate::{Confirmation, Connection, HEAD, Reader, Writer};
#[cfg(unix)]
use std::process::Command;
use std::{fs, io, process, time::Duration};

#[cfg(unix)]
fn terminate(server: &Server) -> io::Result<()> {
    let pid = server.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()?
            .success()
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn shutdown_counts_records_per_writer() -> io::Result<()> {
    let log = std::env::temp_dir().join(format!("linerate-stop-{}", process::id()));
    fs::create_dir(&log)?;
    let (mut server, addr) = start(&log)?;
    let timeout = Duration::from_secs(5);
    let mut reader = Reader::connect(addr, HEAD)?;
    let mut a = Writer::connect(addr)?;
    let mut b = Writer::connect(addr)?;
    reader.set_timeout(timeout)?;
    a.set_timeout(timeout)?;
    b.set_timeout(timeout)?;
    a.write(b"hello")?;
    a.notify(u64::MAX)?;
    a.write(b"world!")?;
    a.flush()?;
    b.write(b"hey")?;
    b.flush()?;
    let (mut writer, mut replies) = a.split()?;
    // All three writes have reached the server, regardless of TCP timing.
    for _ in 0..3 {
        reader.next()?;
    }
    terminate(&server)?;
    assert_eq!(
        replies.recv_confirmation()?,
        Confirmation::Written(u64::MAX)
    );
    assert_eq!(replies.recv_confirmation()?, Confirmation::Goodbye(2));
    assert_eq!(b.recv_confirmation()?, Confirmation::Goodbye(1));
    assert!(writer.keepalive().is_err());
    assert_eq!(
        replies.recv_confirmation().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert!(server.0.wait()?.success());
    {
        let (_restarted, addr) = start(&log)?;
        assert_eq!(Connection::connect(addr)?.head()?, 3);
    }
    fs::remove_dir_all(log)
}

#[test]
fn live_then_replay_after_trim_and_restart() -> io::Result<()> {
    let log = std::env::temp_dir().join(format!("linerate-test-{}", process::id()));
    fs::create_dir(&log)?;
    let timeout = Duration::from_secs(5);
    let mut records = Vec::new();
    {
        let (_server, addr) = start(&log)?;
        let mut reader = Reader::connect(addr, HEAD)?;
        reader.set_timeout(timeout)?;
        let mut a = Writer::connect(addr)?;
        let mut b = Writer::connect(addr)?;
        for writer in [&a, &b] {
            writer.set_timeout(timeout)?;
        }
        for i in 0..8 {
            a.write(&[0, i])?;
            a.notify(i.into())?;
            b.write(&[1, i])?;
            b.notify(i.into())?;
        }
        for writer in [&mut a, &mut b] {
            let mut last = None;
            while last != Some(7) {
                let Confirmation::Written(w) = writer.recv_confirmation()? else {
                    panic!("unexpected shutdown");
                };
                assert!(w <= 7 && last.is_none_or(|prev| prev < w));
                last = Some(w);
            }
        }
        let mut next = [0, 0];
        for id in 0..16 {
            let record = reader.next()?;
            assert_eq!(record.id, id);
            let writer = record.payload[0] as usize;
            assert_eq!(record.payload, [writer as u8, next[writer]]);
            next[writer] += 1;
            records.push(record.payload.to_vec());
        }
        assert_eq!(next, [8, 8]);
        assert_eq!(Connection::connect(addr)?.trim_before(3)?, 3);
    }
    {
        let (_restarted, addr) = start(&log)?;
        let mut conn = Connection::connect(addr)?;
        conn.set_timeout(timeout)?;
        assert_eq!(conn.first()?, 3);
        assert_eq!(conn.head()?, 16);
        let mut replay = conn.start_read(0)?;
        assert_eq!(replay.next_offset(), 3);
        for expected in &records[3..] {
            assert_eq!(replay.next()?.payload, expected);
        }
        let mut conn = Connection::connect(addr)?;
        conn.set_timeout(timeout)?;
        assert_eq!(conn.trim_before(3)?, 3);
        let mut writer = conn.start_write()?;
        writer.write(b"next")?;
        writer.flush()?;
        let record = replay.next()?;
        assert_eq!((record.id, record.payload), (16, b"next".as_slice()));
    }
    fs::remove_dir_all(log)
}

#[cfg(unix)]
#[test]
fn unix_streams_and_socket_lifetime() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("linerate-unix-{}", process::id()));
    fs::create_dir(&dir)?;
    let log = dir.join("log");
    let path = dir.join("server.sock");
    let address = format!("unix:{}", path.display());
    let timeout = Duration::from_secs(5);
    {
        let (mut server, banner) = launch(&log, &address)?;
        assert!(banner.contains(&format!("listen={address} ")));
        let mut reader = Reader::connect_unix(&path, HEAD)?;
        reader.set_timeout(timeout)?;
        reader.keepalive()?;
        let mut writer = Writer::connect_unix(&path)?;
        writer.set_timeout(timeout)?;
        writer.write(b"one")?;
        writer.write(&[42; linerate::MAX_PAYLOAD])?;
        writer.notify(0)?;
        let (_writer, mut replies) = writer.split()?;
        assert_eq!(replies.recv_confirmation()?, Confirmation::Written(0));
        assert_eq!(reader.next()?.payload, b"one");
        assert_eq!(reader.next()?.payload, &[42; linerate::MAX_PAYLOAD]);
        let mut conn = Connection::connect_unix(&path)?;
        conn.set_timeout(timeout)?;
        assert_eq!(conn.head()?, 2);
        assert_eq!(conn.trim_before(1)?, 1);
        terminate(&server)?;
        assert_eq!(replies.recv_confirmation()?, Confirmation::Goodbye(2));
        assert!(server.0.wait()?.success());
        assert!(!path.exists());
    }
    {
        let (mut server, _) = launch(&log, &address)?;
        let mut conn = Connection::connect_unix(&path)?;
        conn.set_timeout(timeout)?;
        assert_eq!(conn.first()?, 1);
        let mut replay = conn.start_read(0)?;
        assert_eq!(replay.next_offset(), 1);
        assert_eq!(replay.next()?.payload, &[42; linerate::MAX_PAYLOAD]);
        // Even a successful shutdown must leave a replacement file alone.
        fs::remove_file(&path)?;
        fs::write(&path, b"replacement")?;
        terminate(&server)?;
        assert!(server.0.wait()?.success());
    }
    let result = Command::new(env!("CARGO_BIN_EXE_linerate"))
        .args([
            "--listen",
            &address,
            "--window-mib",
            "1",
            "--replay-slots",
            "1",
            "--log",
        ])
        .arg(&log)
        .output()?;
    assert!(!result.status.success());
    assert_eq!(fs::read(&path)?, b"replacement");
    fs::remove_dir_all(dir)
}
