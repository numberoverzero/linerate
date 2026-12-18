use std::io;

pub const HEAD: u64 = u64::MAX;
pub const MAX_PAYLOAD: usize = 65_534;
pub const CONTROL_LEN: usize = 12;

pub const KEEPALIVE: u16 = 1;
pub const NOTIFY: u16 = 2;
pub const WRITTEN: u16 = 4;
pub const GET_HEAD: u16 = 5;
pub const GET_FIRST: u16 = 6;
pub const TRIM_BEFORE: u16 = 7;
pub const HEAD_REPLY: u16 = 8;
pub const FIRST: u16 = 9;
pub const TRIMMED: u16 = 10;
pub const INVALID_OFFSET: u16 = 11;
pub const START_READ: u16 = 12;
pub const START_WRITE: u16 = 13;
pub const READING: u16 = 14;
pub const BUSY: u16 = 15;
pub const GOODBYE: u16 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Control {
    pub op: u16,
    pub value: u64,
}

impl Control {
    pub const PING: Self = Self {
        op: KEEPALIVE,
        value: 0,
    };

    pub fn encode(self) -> [u8; CONTROL_LEN] {
        let mut buf = [0; CONTROL_LEN];
        buf[2..4].copy_from_slice(&self.op.to_le_bytes());
        buf[4..].copy_from_slice(&self.value.to_le_bytes());
        buf
    }

    pub fn decode(buf: [u8; CONTROL_LEN]) -> io::Result<Self> {
        let op = u16::from_le_bytes([buf[2], buf[3]]);
        let value = u64::from_le_bytes(buf[4..].try_into().unwrap());
        let valid = match op {
            KEEPALIVE | GET_HEAD | GET_FIRST | START_WRITE | BUSY => value == 0,
            NOTIFY | WRITTEN | TRIM_BEFORE | HEAD_REPLY | FIRST | TRIMMED | INVALID_OFFSET
            | START_READ | READING | GOODBYE => true,
            _ => false,
        };
        if buf[..2] != [0, 0] || !valid {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid control frame",
            ));
        }
        Ok(Self { op, value })
    }
}

fn validate_payload(payload: &[u8]) -> io::Result<()> {
    if !(1..=MAX_PAYLOAD).contains(&payload.len()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid payload length",
        ));
    }
    Ok(())
}

fn validate_watermark(last: Option<u64>, watermark: u64) -> io::Result<()> {
    if last.is_some_and(|last| watermark <= last) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "watermark must increase",
        ));
    }
    Ok(())
}

mod client;
pub use client::{Confirmation, Confirmations, Connection, Reader, Record, Writer};

mod connection;
pub mod embedded;
mod log;
mod memory;
mod reader;
mod replay;
mod ring;
mod segments;
mod server;
mod transport;
mod writer;

pub use embedded::Log;
pub use segments::CAPACITY as SEGMENT_BYTES;
pub use server::serve;
