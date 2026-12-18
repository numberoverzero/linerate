use crate::{connection, log::Log, replay::Pool, server::Phase};
#[cfg(unix)]
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::PathBuf,
};
use std::{io, sync::Arc};
#[cfg(unix)]
use tokio::net::{UnixListener, unix};
use tokio::{
    io::AsyncWrite,
    net::{TcpListener, tcp},
    sync::watch,
};

pub enum Listener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener, SocketPath),
}

impl Listener {
    pub async fn bind(address: &str) -> io::Result<Self> {
        let Some(path) = address.strip_prefix("unix:") else {
            return Ok(Self::Tcp(TcpListener::bind(address).await?));
        };
        if path.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing Unix socket path",
            ));
        }
        #[cfg(unix)]
        {
            // Never unlink an existing name to make bind succeed.
            let listener = UnixListener::bind(path)?;
            let meta = fs::symlink_metadata(path)?;
            let guard = SocketPath {
                path: path.into(),
                dev: meta.dev(),
                ino: meta.ino(),
            };
            Ok(Self::Unix(listener, guard))
        }
        #[cfg(not(unix))]
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Unix sockets require Unix",
        ))
    }

    pub fn local_addr(&self) -> io::Result<String> {
        match self {
            Self::Tcp(listener) => Ok(listener.local_addr()?.to_string()),
            #[cfg(unix)]
            Self::Unix(_, guard) => Ok(format!("unix:{}", guard.path.display())),
        }
    }

    // Choose the transport once per connection, before spawning its task.
    pub async fn accept(
        &self,
        log: &Log,
        replay: &Arc<Pool>,
        phase: &watch::Sender<Phase>,
    ) -> io::Result<()> {
        let session = || (log.clone(), replay.clone(), phase.subscribe());
        match self {
            Self::Tcp(listener) => {
                let (mut socket, _) = listener.accept().await?;
                let (log, replay, phase) = session();
                tokio::spawn(async move {
                    socket.set_nodelay(true)?;
                    let (input, output) = socket.split();
                    connection::serve(input, output, log, replay, phase).await
                });
            }
            #[cfg(unix)]
            Self::Unix(listener, _) => {
                let (mut socket, _) = listener.accept().await?;
                let (log, replay, phase) = session();
                tokio::spawn(async move {
                    let (input, output) = socket.split();
                    connection::serve(input, output, log, replay, phase).await
                });
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
pub struct SocketPath {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
impl Drop for SocketPath {
    fn drop(&mut self) {
        // The name may have been removed or rebound while the server ran.
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && meta.file_type().is_socket()
            && (meta.dev(), meta.ino()) == (self.dev, self.ino)
            && let Err(e) = fs::remove_file(&self.path)
        {
            eprintln!("could not remove socket {}: {e}", self.path.display());
        }
    }
}

// Live views only survive one nonblocking write. Wait for space separately.
pub trait Output: AsyncWrite + Unpin {
    fn writable(&self) -> impl Future<Output = io::Result<()>>;
    fn try_write(&self, bytes: &[u8]) -> io::Result<usize>;
    fn try_write_vectored(&self, slices: &[io::IoSlice<'_>]) -> io::Result<usize>;
}

macro_rules! output {
    ($net:ident) => {
        impl Output for $net::WriteHalf<'_> {
            fn writable(&self) -> impl Future<Output = io::Result<()>> {
                self.writable()
            }

            fn try_write(&self, bytes: &[u8]) -> io::Result<usize> {
                self.try_write(bytes)
            }

            fn try_write_vectored(&self, slices: &[io::IoSlice<'_>]) -> io::Result<usize> {
                self.try_write_vectored(slices)
            }
        }
    };
}

output!(tcp);
#[cfg(unix)]
output!(unix);
