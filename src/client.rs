use crate::{
    BUSY, CONTROL_LEN, Control, FIRST, GET_FIRST, GET_HEAD, GOODBYE, HEAD_REPLY, INVALID_OFFSET,
    KEEPALIVE, MAX_PAYLOAD, NOTIFY, READING, START_READ, START_WRITE, TRIM_BEFORE, TRIMMED,
    WRITTEN,
};
use std::{
    io::{self, BufWriter, Error, ErrorKind, Read, Write},
    net::{Shutdown, TcpStream, ToSocketAddrs},
    time::Duration,
};
#[cfg(unix)]
use std::{os::unix::net::UnixStream, path::Path};

const RECORD_BUFFER: usize = 256 * 1024;
const CONFIRMATION_BUFFER: usize = 4 * 1024;

const _: () = {
    assert!(RECORD_BUFFER >= MAX_PAYLOAD + 2);
    assert!(CONFIRMATION_BUFFER >= CONTROL_LEN);
};

// Keep the concrete stream type through the buffered reader and writer.
pub trait Socket: Read + Write + Sized {
    fn set_timeout(&self, duration: Duration) -> io::Result<()>;
    fn shutdown(&self, how: Shutdown) -> io::Result<()>;
    fn try_clone(&self) -> io::Result<Self>;
}

macro_rules! socket {
    ($ty:ty) => {
        impl Socket for $ty {
            fn set_timeout(&self, duration: Duration) -> io::Result<()> {
                self.set_read_timeout(Some(duration))?;
                self.set_write_timeout(Some(duration))
            }

            fn shutdown(&self, how: Shutdown) -> io::Result<()> {
                <$ty>::shutdown(self, how)
            }

            fn try_clone(&self) -> io::Result<Self> {
                <$ty>::try_clone(self)
            }
        }
    };
}

socket!(TcpStream);
#[cfg(unix)]
socket!(UnixStream);

/// A command connection. Starting a reader or writer consumes it.
pub struct Connection<S = TcpStream> {
    socket: S,
}

impl Connection {
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        let socket = TcpStream::connect(addr)?;
        socket.set_nodelay(true)?;
        Ok(Self { socket })
    }
}

#[cfg(unix)]
impl Connection<UnixStream> {
    /// Connect to a Unix domain stream socket at the given filesystem path.
    pub fn connect_unix(path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            socket: UnixStream::connect(path)?,
        })
    }
}

impl<S: Socket> Connection<S> {
    pub fn set_timeout(&self, duration: Duration) -> io::Result<()> {
        self.socket.set_timeout(duration)
    }

    fn exchange(&mut self, command: Control) -> io::Result<Control> {
        self.socket.write_all(&command.encode())?;
        let mut frame = [0; CONTROL_LEN];
        self.socket.read_exact(&mut frame)?;
        Control::decode(frame)
    }

    fn request(&mut self, op: u16, value: u64, expected: u16) -> io::Result<u64> {
        let reply = self.exchange(Control { op, value }).inspect_err(|_| {
            // After a timeout, a late reply could be mistaken for the next response.
            let _ = self.socket.shutdown(Shutdown::Both);
        })?;
        match reply.op {
            code if code == expected => Ok(reply.value),
            BUSY if op == START_READ => Err(Error::new(
                ErrorKind::WouldBlock,
                "replay capacity exhausted",
            )),
            INVALID_OFFSET if op == TRIM_BEFORE => Err(Error::new(
                ErrorKind::InvalidInput,
                format!("trim offset {value} exceeds head {}", reply.value),
            )),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }

    pub fn head(&mut self) -> io::Result<u64> {
        self.request(GET_HEAD, 0, HEAD_REPLY)
    }

    pub fn first(&mut self) -> io::Result<u64> {
        self.request(GET_FIRST, 0, FIRST)
    }

    /// Trim strictly before this ID and return the resulting durable horizon.
    pub fn trim_before(&mut self, id: u64) -> io::Result<u64> {
        self.request(TRIM_BEFORE, id, TRIMMED)
    }

    /// Use `next_offset()` to check the accepted ID before processing records.
    pub fn start_read(mut self, offset: u64) -> io::Result<Reader<S>> {
        let next = self.request(START_READ, offset, READING)?;
        Ok(Reader {
            socket: self.socket,
            input: Input::new(RECORD_BUFFER),
            next,
        })
    }

    /// Enter write mode. Use `notify` to request watermark confirmations.
    pub fn start_write(mut self) -> io::Result<Writer<S>> {
        let command = Control {
            op: START_WRITE,
            value: 0,
        };
        self.socket.write_all(&command.encode())?;
        Ok(Writer {
            out: BufWriter::with_capacity(RECORD_BUFFER, self.socket),
            input: Some(Input::new(CONFIRMATION_BUFFER)),
            last: None,
        })
    }
}

struct Input {
    bytes: Vec<u8>,
    start: usize,
    end: usize,
}

impl Input {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: vec![0; capacity],
            start: 0,
            end: 0,
        }
    }

    // Keep a partial frame intact across short reads and timeouts.
    fn require(&mut self, socket: &mut impl Read, n: usize) -> io::Result<()> {
        while self.end - self.start < n {
            if self.start + n > self.bytes.len() {
                self.bytes.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
            }
            match socket.read(&mut self.bytes[self.end..]) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(read) => self.end += read,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn take(&mut self, n: usize) -> &[u8] {
        let pos = self.start;
        self.start += n;
        &self.bytes[pos..self.start]
    }

    fn control(&mut self, socket: &mut impl Read) -> io::Result<Control> {
        self.require(socket, CONTROL_LEN)?;
        Control::decode(self.take(CONTROL_LEN).try_into().unwrap())
    }

    fn confirmation(&mut self, socket: &mut impl Socket) -> io::Result<Confirmation> {
        loop {
            let control = self.control(socket)?;
            match control.op {
                KEEPALIVE => continue,
                WRITTEN => return Ok(Confirmation::Written(control.value)),
                GOODBYE => {
                    // Stop both split and unsplit writers. A later reset cannot undo the count.
                    let _ = socket.shutdown(Shutdown::Write);
                    return Ok(Confirmation::Goodbye(control.value));
                }
                _ => return Err(ErrorKind::InvalidData.into()),
            }
        }
    }
}

pub struct Writer<S: Write = TcpStream> {
    out: BufWriter<S>,
    input: Option<Input>,
    last: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Confirmation {
    /// Confirms this watermark and all earlier ones on this connection.
    Written(u64),
    /// Final count of durable records. Receiving it shuts down the socket's send side.
    Goodbye(u64),
}

pub struct Confirmations<S = TcpStream> {
    socket: S,
    input: Input,
}

impl<S: Socket> Confirmations<S> {
    pub fn recv_confirmation(&mut self) -> io::Result<Confirmation> {
        self.input.confirmation(&mut self.socket)
    }
}

impl Writer {
    pub fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Connection::connect(addr)?.start_write()
    }
}

#[cfg(unix)]
impl Writer<UnixStream> {
    /// Connect to a Unix domain stream socket at the given filesystem path.
    pub fn connect_unix(path: impl AsRef<Path>) -> io::Result<Self> {
        Connection::connect_unix(path)?.start_write()
    }
}

impl<S: Socket> Writer<S> {
    pub fn set_timeout(&self, duration: Duration) -> io::Result<()> {
        self.out.get_ref().set_timeout(duration)
    }

    /// Queue a record. Use `notify` to request confirmation.
    pub fn write(&mut self, payload: &[u8]) -> io::Result<()> {
        crate::validate_payload(payload)?;
        self.out.write_all(&(payload.len() as u16).to_le_bytes())?;
        self.out.write_all(payload)
    }

    /// Flush the client buffer to the socket without requesting confirmation.
    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }

    /// Flush records and request a cumulative reply. Watermarks must strictly increase.
    pub fn notify(&mut self, watermark: u64) -> io::Result<()> {
        crate::validate_watermark(self.last, watermark)?;
        self.out.write_all(
            &Control {
                op: NOTIFY,
                value: watermark,
            }
            .encode(),
        )?;
        // A timed-out flush can leave the marker queued for the next flush.
        self.last = Some(watermark);
        self.flush()
    }

    pub fn keepalive(&mut self) -> io::Result<()> {
        self.out.write_all(&Control::PING.encode())?;
        self.flush()
    }

    fn already_split() -> Error {
        Error::new(ErrorKind::InvalidInput, "confirmations already split")
    }

    pub fn recv_confirmation(&mut self) -> io::Result<Confirmation> {
        let input = self.input.as_mut().ok_or_else(Self::already_split)?;
        input.confirmation(self.out.get_mut())
    }

    /// Allow a separate thread to drain confirmations while the writer keeps sending.
    pub fn split(mut self) -> io::Result<(Self, Confirmations<S>)> {
        let socket = self.out.get_ref().try_clone()?;
        let input = self.input.take().ok_or_else(Self::already_split)?;
        Ok((self, Confirmations { socket, input }))
    }
}

pub struct Reader<S = TcpStream> {
    socket: S,
    input: Input,
    next: u64,
}

#[derive(Debug)]
pub struct Record<'a> {
    pub id: u64,
    pub payload: &'a [u8],
}

impl Reader {
    /// Use next_offset() to check where the server clamped the requested offset.
    pub fn connect(addr: impl ToSocketAddrs, offset: u64) -> io::Result<Self> {
        Connection::connect(addr)?.start_read(offset)
    }
}

#[cfg(unix)]
impl Reader<UnixStream> {
    /// Connect to a Unix domain stream socket at the given filesystem path.
    pub fn connect_unix(path: impl AsRef<Path>, offset: u64) -> io::Result<Self> {
        Connection::connect_unix(path)?.start_read(offset)
    }
}

impl<S: Socket> Reader<S> {
    pub fn next_offset(&self) -> u64 {
        self.next
    }

    pub fn set_timeout(&self, duration: Duration) -> io::Result<()> {
        self.socket.set_timeout(duration)
    }

    pub fn keepalive(&mut self) -> io::Result<()> {
        self.socket.write_all(&Control::PING.encode())
    }

    #[allow(
        clippy::should_implement_trait,
        reason = "The payload borrows this reader"
    )]
    pub fn next(&mut self) -> io::Result<Record<'_>> {
        let input = &mut self.input;
        loop {
            input.require(&mut self.socket, 2)?;
            let prefix = &input.bytes[input.start..input.start + 2];
            let len = u16::from_le_bytes(prefix.try_into().unwrap()) as usize;
            if len == 0 {
                if input.control(&mut self.socket)?.op != KEEPALIVE {
                    return Err(ErrorKind::InvalidData.into());
                }
                continue;
            }
            if len > MAX_PAYLOAD {
                return Err(Error::new(ErrorKind::InvalidData, "invalid record length"));
            }
            input.require(&mut self.socket, len + 2)?;
            let id = self.next;
            self.next += 1;
            return Ok(Record {
                id,
                payload: &input.take(len + 2)[2..],
            });
        }
    }
}
