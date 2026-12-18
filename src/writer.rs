use crate::{CONTROL_LEN, Control, GOODBYE, KEEPALIVE, NOTIFY, WRITTEN};
use crate::{
    log::{Input, MAX_RUN},
    server::{IDLE, Phase},
};
use bytes::{Buf, BytesMut};
use tokio::{
    io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, watch},
};

const INITIAL_READ_CAPACITY: usize = 64 * 1024;
const READ_RESERVE: usize = 8 * 1024;

const _: () = assert!(MAX_RUN >= crate::MAX_PAYLOAD + 2);

// Forward a contiguous run of complete frames, stopping before any control.
fn prefix(buf: &[u8]) -> io::Result<(usize, u64)> {
    let mut records = 0;
    let mut pos = 0;
    while pos + 2 <= buf.len() {
        let len = u16::from_le_bytes([buf[pos], buf[pos + 1]]);
        if len == u16::MAX {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let end = pos + 2 + len as usize;
        if len == 0 || end > buf.len() {
            break;
        }
        pos = end;
        records += 1;
    }
    Ok((pos, records))
}

async fn receive(
    input: &mut (impl AsyncRead + Unpin),
    buf: &mut BytesMut,
    tx: &mpsc::Sender<Input>,
    done: watch::Sender<u64>,
    admitted: &mut u64,
) -> io::Result<()> {
    let mut last = None;
    loop {
        let (n, count) = prefix(buf)?;
        if n > 0 {
            tx.send(Input::Records(buf.split_to(n).freeze()))
                .await
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            *admitted += count;
        }
        if let Some(frame @ [0, 0, ..]) = buf.first_chunk::<CONTROL_LEN>() {
            let ctl = Control::decode(*frame)?;
            buf.advance(CONTROL_LEN);
            match ctl.op {
                KEEPALIVE => continue,
                NOTIFY if last.is_none_or(|w| ctl.value > w) => {
                    last = Some(ctl.value);
                    tx.send(Input::Notify(done.clone(), ctl.value))
                        .await
                        .map_err(|_| io::ErrorKind::BrokenPipe)?;
                    continue;
                }
                _ => return Err(io::ErrorKind::InvalidData.into()),
            }
        }
        let room = MAX_RUN - buf.len();
        buf.reserve(READ_RESERVE.min(room));
        if input.take(room as u64).read_buf(buf).await? == 0 {
            return Ok(());
        }
    }
}

async fn send_replies(
    output: &mut (impl AsyncWrite + Unpin),
    mut completed: watch::Receiver<u64>,
) -> io::Result<()> {
    loop {
        let reply = match tokio::time::timeout(IDLE, completed.changed()).await {
            Ok(Ok(())) => Control {
                op: WRITTEN,
                value: *completed.borrow_and_update(),
            },
            Ok(Err(_)) => return Ok(()),
            Err(_) => Control::PING,
        };
        output.write_all(&reply.encode()).await?;
    }
}

pub async fn serve(
    mut input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
    tx: mpsc::Sender<Input>,
    mut phase: watch::Receiver<Phase>,
) -> io::Result<()> {
    let (done, completed) = watch::channel(0u64);
    let mut buf = BytesMut::with_capacity(INITIAL_READ_CAPACITY);
    let mut admitted = 0;
    {
        let replies = send_replies(&mut output, completed);
        tokio::pin!(replies);
        tokio::select! {
            biased;
            _ = phase.changed() => (),
            _ = tx.closed() => return Err(io::ErrorKind::BrokenPipe.into()),
            result = &mut replies => return result,
            // EOF drops done. Queued requests keep replies alive until publication.
            Err(e) = receive(&mut input, &mut buf, &tx, done, &mut admitted) => return Err(e),
        }
        // Release the queue before resuming a possibly partial reply.
        drop(tx);
        replies.await?;
    }
    // The last NOTIFY may precede records that are still waiting for sync.
    phase
        .wait_for(|p| *p == Phase::Drained)
        .await
        .map_err(|_| io::ErrorKind::BrokenPipe)?;
    let goodbye = Control {
        op: GOODBYE,
        value: admitted,
    };
    output.write_all(&goodbye.encode()).await?;
    // Closing with unread input can reset the connection and lose GOODBYE.
    output.shutdown().await?;
    // The append thread has released all runs split from this buffer.
    buf.clear();
    buf.reserve(READ_RESERVE);
    while input.read_buf(&mut buf).await? != 0 {
        buf.clear();
    }
    Ok(())
}
