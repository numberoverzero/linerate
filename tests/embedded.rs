mod common;

use linerate::{Confirmation, HEAD, Log, MAX_PAYLOAD, Reader, Writer};
use std::{fs, io, path::PathBuf, process, time::Duration};
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(10);

fn directory(name: &str) -> io::Result<PathBuf> {
    let path = std::env::temp_dir().join(format!("linerate-{name}-{}", process::id()));
    fs::create_dir(&path)?;
    Ok(path)
}

#[tokio::test]
async fn live_reader_follows_independently_confirmed_writers() -> io::Result<()> {
    async fn produce(log: &Log, tag: u8) -> io::Result<()> {
        let mut writer = log.writer();
        let base = u64::from(tag) * 8;
        for i in 0..8 {
            writer.write(&[tag, i]).await?;
            writer.notify(base + u64::from(i)).await?;
            tokio::task::yield_now().await;
        }
        // Confirmations can coalesce, but never across writers.
        let mut last = None;
        while last != Some(base + 7) {
            let mark = writer.recv_confirmation().await?;
            assert!((base..=base + 7).contains(&mark) && last.is_none_or(|n| mark > n));
            last = Some(mark);
        }
        writer.close().await
    }

    let path = directory("writers")?;
    let log = Log::open(&path, 1, 1)?;
    timeout(TIMEOUT, async {
        let mut reader = log.reader(HEAD).await?;
        let follow = async {
            let mut next = [0, 0];
            for id in 0..16 {
                let record = reader.next().await?;
                assert_eq!(record.id, id);
                let tag = record.payload[0] as usize;
                assert_eq!(record.payload, [tag as u8, next[tag]]);
                next[tag] += 1;
            }
            assert_eq!(next, [8, 8]);
            Ok::<_, io::Error>(())
        };
        tokio::try_join!(biased; follow, produce(&log, 0), produce(&log, 1))
    })
    .await??;
    assert_eq!(log.head()?, 16);
    log.close()?;
    fs::remove_dir_all(path)
}

#[tokio::test]
async fn lagging_reader_reassembles_split_lengths_and_returns_to_live() -> io::Result<()> {
    let path = directory("lag")?;
    let log = Log::open(&path, 1, 1)?;
    let mut writer = log.writer();
    // End one byte short of 64 KiB. Later lengths straddle both ring pages
    // and 256 KiB replay reads. The reader falls more than a full window behind.
    let data: Vec<_> = (0..35u8)
        .map(|i| vec![i; MAX_PAYLOAD - usize::from(i == 0)])
        .collect();
    {
        let mut reader = log.reader(HEAD).await?;
        for payload in &data {
            writer.write(payload).await?;
        }
        writer.sync().await?;
        assert_eq!(log.head()?, data.len() as u64);
        for (id, expected) in data.iter().enumerate() {
            let record = timeout(TIMEOUT, reader.next()).await??;
            assert_eq!(record.id, id as u64);
            assert!(record.payload == expected, "payload mismatch at {id}");
        }
        writer.write(b"tail").await?;
        writer.close().await?;
        assert_eq!(timeout(TIMEOUT, reader.next()).await??.payload, b"tail");
        // Paused readers release the single replay slot after both seeks and reads.
        let mut replay = log.reader(5).await?;
        let mut other = log.reader(0).await?;
        assert!(other.next().await?.payload == data[0]);
        assert_eq!(reader.next_offset(), 36);
        assert_eq!(log.reader(HEAD).await?.next_offset(), 36);
        assert_eq!(replay.next_offset(), 5);
        assert!(replay.next().await?.payload == data[5]);
    }
    log.close()?;
    fs::remove_dir_all(path)
}

#[tokio::test]
async fn exclusive_open_trim_and_drain_on_drop() -> io::Result<()> {
    let path = directory("exclusive")?;
    assert!(Log::open(&path, 0, 1).is_err());
    assert!(Log::open(&path, 1, 0).is_err());
    {
        let log = Log::open(&path, 32, 16)?;
        assert!(Log::open(&path, 1, 1).is_err());
        let mut writer = log.writer();
        assert!(writer.write(&[]).await.is_err());
        assert!(writer.write(&vec![0; MAX_PAYLOAD + 1]).await.is_err());
        writer.write(b"old").await?;
        writer.notify(u64::MAX).await?;
        assert_eq!(
            timeout(TIMEOUT, writer.recv_confirmation()).await??,
            u64::MAX
        );
        assert!(writer.notify(u64::MAX).await.is_err());
        assert!(writer.notify(0).await.is_err());
        writer.write(b"kept").await?;
        writer.sync().await?;
        let mut stale = log.reader(0).await?;
        assert!(log.trim_before(3).await.is_err());
        assert_eq!(log.trim_before(1).await?, 1);
        assert_eq!(log.trim_before(0).await?, 1);
        let err = timeout(TIMEOUT, stale.next()).await?.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted);
        writer.write(b"queued").await?;
        writer.flush().await?;
        // Dropping the log drains admitted work and releases the lock.
    }
    let log = Log::open(&path, 1, 1)?;
    assert_eq!((log.first()?, log.head()?), (1, 3));
    {
        let mut reader = log.reader(0).await?;
        assert_eq!(reader.next_offset(), 1);
        assert_eq!(reader.next().await?.payload, b"kept");
        assert_eq!(reader.next().await?.payload, b"queued");
    }
    log.close()?;
    fs::remove_dir_all(path)
}

#[tokio::test]
async fn embedded_and_tcp_reopen_each_others_records() -> io::Result<()> {
    let path = directory("interop")?;
    let log = Log::open(&path, 1, 1)?;
    let mut writer = log.writer();
    writer.write(b"embedded").await?;
    writer.close().await?;
    log.close()?;
    {
        let (_server, addr) = common::start(&path)?;
        let mut reader = Reader::connect(addr, 0)?;
        reader.set_timeout(TIMEOUT)?;
        assert_eq!(reader.next()?.payload, b"embedded");
        let mut writer = Writer::connect(addr)?;
        writer.set_timeout(TIMEOUT)?;
        writer.write(b"tcp")?;
        writer.notify(1)?;
        assert_eq!(writer.recv_confirmation()?, Confirmation::Written(1));
    }
    let log = Log::open(&path, 1, 1)?;
    assert_eq!(log.head()?, 2);
    assert_eq!(log.reader(1).await?.next().await?.payload, b"tcp");
    log.close()?;
    fs::remove_dir_all(path)
}

#[tokio::test]
async fn acknowledgements_survive_writer_close() -> io::Result<()> {
    let path = directory("notifications")?;
    let log = Log::open(&path, 1, 1)?;
    let mut w = log.writer();
    let mut confirmations = w.take_confirmations()?;
    assert!(w.take_confirmations().is_err());
    assert!(w.recv_confirmation().await.is_err());
    w.write(b"first").await?;
    w.notify(0).await?;
    w.write(b"second").await?;
    w.close().await?;
    assert_eq!(confirmations.recv_confirmation().await?, 0);
    assert!(confirmations.recv_confirmation().await.is_err());
    assert_eq!(log.head()?, 2);
    log.close()?;
    fs::remove_dir_all(path)
}

#[tokio::test]
async fn failed_trim_stops_the_engine_and_returns_the_error() -> io::Result<()> {
    let path = directory("fatal")?;
    let log = Log::open(&path, 1, 1)?;
    let mut writer = log.writer();
    let payload = vec![1; MAX_PAYLOAD];
    for _ in 0..18 {
        writer.write(&payload).await?;
    }
    writer.close().await?;
    // Force the trim's sparse-index walk to fail outside the live window.
    let segment = path.join("0000000000000000.seg");
    let missing = path.join("missing");
    fs::rename(&segment, &missing)?;
    assert!(log.trim_before(1).await.is_err());
    assert!(log.head().is_err());
    assert!(log.writer().write(b"stopped").await.is_err());
    let error = log.close().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    fs::rename(missing, segment)?;
    let log = Log::open(&path, 1, 1)?;
    assert_eq!((log.first()?, log.head()?), (0, 18));
    log.close()?;
    fs::remove_dir_all(path)
}
