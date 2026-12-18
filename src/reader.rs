use crate::{BUSY, Control, KEEPALIVE, READING};
use crate::{
    connection::read_control,
    log::Log,
    replay::{self, Pool},
    server::IDLE,
    transport::Output,
};
use std::{io, sync::Arc};
use tokio::io::{AsyncRead, AsyncWriteExt};

async fn controls(mut input: impl AsyncRead + Unpin) -> io::Result<()> {
    loop {
        if read_control(&mut input).await?.op != KEEPALIVE {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
}

pub async fn serve(
    input: impl AsyncRead + Unpin,
    mut output: impl Output,
    log: Log,
    replay: Arc<Pool>,
    requested: u64,
) -> io::Result<()> {
    let mut published = log.published;
    let acquire = || replay.take(log.root.clone());
    let Some((id, mut pos, mut slot)) = replay::seek(&mut published, requested, acquire).await?
    else {
        return output
            .write_all(&Control { op: BUSY, value: 0 }.encode())
            .await;
    };
    let reply = Control {
        op: READING,
        value: id,
    }
    .encode();
    replay::until_trim(&mut published, pos, output.write_all(&reply)).await?;
    let deliver = async {
        loop {
            let (end, view) = {
                let state = published.borrow_and_update();
                if pos < state.first_byte {
                    return Ok(());
                }
                let view = (pos >= state.floor && pos < state.end)
                    .then(|| state.ring.view(pos, state.end));
                (state.end, view)
            };
            if pos == end {
                match tokio::time::timeout(IDLE, published.changed()).await {
                    Ok(Ok(())) => (),
                    Ok(Err(_)) => return Ok(()),
                    Err(_) => {
                        replay::until_trim(
                            &mut published,
                            pos,
                            output.write_all(&Control::PING.encode()),
                        )
                        .await?;
                    }
                }
                continue;
            }
            let Some(view) = view else {
                let source = slot
                    .take()
                    .or_else(acquire)
                    .ok_or(io::ErrorKind::WouldBlock)?;
                pos = source.deliver(&output, &mut published, pos).await?;
                continue;
            };
            match view.send(&output) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => pos += n as u64,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    tokio::select! {
                        ready = output.writable() => ready?,
                        Ok(_) = published.wait_for(|state| pos < state.floor || pos < state.first_byte) => (),
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    };
    tokio::select! {
        r = controls(input) => r,
        r = deliver => r,
    }
}
