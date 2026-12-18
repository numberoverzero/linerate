use crate::{
    CONTROL_LEN, Control, FIRST, GET_FIRST, GET_HEAD, HEAD_REPLY, INVALID_OFFSET, START_READ,
    START_WRITE, TRIM_BEFORE, TRIMMED,
};
use crate::{
    log::{Input, Log, TrimResult},
    reader,
    replay::Pool,
    server::Phase,
    transport::Output,
    writer,
};
use std::{io, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::{oneshot, watch},
};

// A misdirected data frame can be shorter than a control. Reject its
// length without waiting for bytes from another frame.
pub async fn read_control(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Control> {
    let mut frame = [0; CONTROL_LEN];
    let mut filled = 0;
    while filled < CONTROL_LEN {
        let n = input.read(&mut frame[filled..]).await?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        filled += n;
        if frame[..2] != [0, 0] {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    Control::decode(frame)
}

pub async fn serve(
    mut input: impl AsyncRead + Unpin,
    mut output: impl Output,
    log: Log,
    replay: Arc<Pool>,
    mut phase: watch::Receiver<Phase>,
) -> io::Result<()> {
    loop {
        let command = tokio::select! {
            biased;
            _ = phase.changed() => return Ok(()),
            command = read_control(&mut input) => command?,
        };
        let response = match command.op {
            GET_HEAD => Control {
                op: HEAD_REPLY,
                value: log.published.borrow().head,
            },
            GET_FIRST => Control {
                op: FIRST,
                value: log.published.borrow().first_id,
            },
            TRIM_BEFORE => {
                let (reply, result) = oneshot::channel();
                let trim = Input::Trim {
                    before: command.value,
                    reply,
                };
                tokio::select! {
                    biased;
                    _ = phase.changed() => return Ok(()),
                    sent = log.input.send(trim) => sent.map_err(|_| io::ErrorKind::BrokenPipe)?,
                }
                match result.await.map_err(|_| io::ErrorKind::BrokenPipe)? {
                    TrimResult::Trimmed(value) => Control { op: TRIMMED, value },
                    TrimResult::BeyondHead(value) => Control {
                        op: INVALID_OFFSET,
                        value,
                    },
                }
            }
            START_READ => {
                return tokio::select! {
                    _ = phase.changed() => Ok(()),
                    result = reader::serve(input, output, log, replay, command.value) => result,
                };
            }
            START_WRITE => return writer::serve(input, output, log.input, phase).await,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        let frame = response.encode();
        let reply = output.write_all(&frame);
        tokio::pin!(reply);
        tokio::select! {
            _ = phase.changed() => {
                // A blocked final reply must not keep the append queue open.
                drop(log.input);
                return reply.await;
            }
            sent = &mut reply => sent?,
        }
    }
}
