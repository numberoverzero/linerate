use std::{
    io::{self, BufRead, BufReader},
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
};

pub struct Server(pub Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn launch(log: &Path, listen: &str) -> io::Result<(Server, String)> {
    let child = Command::new(env!("CARGO_BIN_EXE_linerate"))
        .args([
            "--listen",
            listen,
            "--window-mib",
            "1",
            "--replay-slots",
            "1",
            "--log",
        ])
        .arg(log)
        .stderr(Stdio::piped())
        .spawn()?;
    let mut server = Server(child);
    let mut banner = String::new();
    BufReader::new(server.0.stderr.as_mut().unwrap()).read_line(&mut banner)?;
    assert!(
        banner.contains(" listen="),
        "server failed to start: {banner}"
    );
    Ok((server, banner))
}

pub fn start(log: &Path) -> io::Result<(Server, SocketAddr)> {
    let (server, banner) = launch(log, "127.0.0.1:0")?;
    let addr = banner
        .split_whitespace()
        .find_map(|s| s.strip_prefix("listen="))
        .unwrap_or_else(|| panic!("server failed to start: {banner}"))
        .parse()
        .unwrap();
    Ok((server, addr))
}
