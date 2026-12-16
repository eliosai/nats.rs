// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A scripted NATS server on 127.0.0.1. A test reads each client operation itself and
//! decides when to answer, so it can hold the client at any step.

#![allow(dead_code)]

use std::time::Duration;

use async_nats::{Client, ConnectOptions, Event};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpListener,
    },
    sync::mpsc,
    time::timeout,
};

pub const WAIT: Duration = Duration::from_secs(10);
pub const HELD: Duration = Duration::from_millis(200);

/// The server's INFO, with `extra` fields appended to its JSON.
pub fn info(extra: &str) -> String {
    format!("INFO {{\"server_id\":\"FAKE\",\"server_name\":\"fake\",\"version\":\"2.14.0\",\"proto\":1,\"headers\":true,\"max_payload\":1048576{extra}}}\r\n")
}

/// One client operation the server read; a publish carries its payload length.
#[derive(Debug, PartialEq)]
pub enum Op {
    Ping,
    Pub(usize),
    Sub(String),
    Unsub(String),
    Other(String),
}

/// One connection the server accepted, past its handshake.
pub struct Peer {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl Peer {
    /// Reads the next operation, or `None` once the client closed the connection.
    pub async fn op(&mut self) -> Option<Op> {
        let mut line = String::new();
        if self.reader.read_line(&mut line).await.ok()? == 0 {
            return None;
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        let op = match words.first().copied()? {
            "PING" => Op::Ping,
            "PUB" | "HPUB" => {
                let len: usize = words.last()?.parse().ok()?;
                let mut payload = vec![0; len + 2];
                self.reader.read_exact(&mut payload).await.ok()?;
                Op::Pub(len)
            }
            "SUB" => Op::Sub(words.last()?.to_string()),
            "UNSUB" => Op::Unsub(words.get(1)?.to_string()),
            other => Op::Other(other.to_string()),
        };
        Some(op)
    }

    /// Reads operations up to and including the next PING, returning the ones before it.
    pub async fn until_ping(&mut self) -> Vec<Op> {
        let mut read = Vec::new();
        loop {
            match timeout(WAIT, self.op())
                .await
                .expect("an operation arrives")
            {
                Some(Op::Ping) => return read,
                Some(op) => read.push(op),
                None => panic!(
                    "the client closed after {} operations, before a PING",
                    read.len()
                ),
            }
        }
    }

    pub async fn send(&mut self, text: &str) {
        self.writer.write_all(text.as_bytes()).await.unwrap();
    }

    /// Whether the client closes the connection within the wait, reading what is left.
    pub async fn closed(&mut self) -> bool {
        timeout(WAIT, async { while self.op().await.is_some() {} })
            .await
            .is_ok()
    }
}

/// Accepts connections on 127.0.0.1 and hands each one over after its handshake.
pub async fn server() -> (String, mpsc::UnboundedReceiver<Peer>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let (peers, accepted) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (reader, writer) = stream.into_split();
            let mut peer = Peer {
                reader: BufReader::new(reader),
                writer,
            };
            peer.send(&info("")).await;
            assert_eq!(peer.until_ping().await, [Op::Other("CONNECT".into())]);
            peer.send("PONG\r\n").await;
            if peers.send(peer).is_err() {
                return;
            }
        }
    });
    (url, accepted)
}

/// Sends a keepalive PING at once and no other for a minute.
pub fn options() -> ConnectOptions {
    ConnectOptions::new().ping_interval(Duration::from_secs(60))
}

/// Connects with the `options`.
pub async fn connect(url: &str) -> Client {
    options().connect(url).await.unwrap()
}

/// Connects with `options`, sending each connection event to the returned receiver.
pub async fn connect_reporting(
    options: ConnectOptions,
    url: &str,
) -> (Client, mpsc::UnboundedReceiver<Event>) {
    let (events, heard) = mpsc::unbounded_channel();
    let client = options
        .event_callback(move |event| {
            let events = events.clone();
            async move {
                let _ = events.send(event);
            }
        })
        .connect(url)
        .await
        .unwrap();
    (client, heard)
}

/// Takes the next connection and reads its first keepalive PING without answering it.
pub async fn keepalive(peers: &mut mpsc::UnboundedReceiver<Peer>) -> Peer {
    let mut peer = timeout(WAIT, peers.recv()).await.unwrap().unwrap();
    assert_eq!(
        peer.until_ping().await,
        [],
        "the keepalive PING comes first"
    );
    peer
}

/// Takes the next connection and answers its first keepalive PING.
pub async fn accepted(peers: &mut mpsc::UnboundedReceiver<Peer>) -> Peer {
    let mut peer = keepalive(peers).await;
    peer.send("PONG\r\n").await;
    peer
}
