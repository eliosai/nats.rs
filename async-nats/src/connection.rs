// Copyright 2020-2022 The NATS Authors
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

//! This module provides a connection implementation for communicating with a NATS server.

use std::collections::VecDeque;
use std::fmt::{self, Display, Write as _};
use std::future::{self, Future};
use std::io::IoSlice;
use std::pin::Pin;
use std::str;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};

#[cfg(feature = "websockets")]
use {
    futures_util::{SinkExt, StreamExt},
    pin_project::pin_project,
    tokio::io::ReadBuf,
    tokio_websockets::WebSocketStream,
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite};
use tracing::trace;

use crate::header::{HeaderMap, HeaderName, HeaderValue, IntoHeaderValue};
use crate::status::StatusCode;
use crate::subject::Subject;
use crate::{ClientOp, ServerError, ServerOp, Statistics};

/// Soft limit for the amount of bytes in [`Connection::write_buf`]
/// and [`Connection::flattened_writes`].
const SOFT_WRITE_BUF_LIMIT: usize = 512 * 1024;
/// How big a single buffer must be before it's written separately
/// instead of being flattened.
const WRITE_FLATTEN_THRESHOLD: usize = 4096;
/// How many buffers to write in a single vectored write call.
const WRITE_VECTORED_CHUNKS: usize = 64;
/// Minimum read buffer target so callers passing `0` never collapse to 64-byte reads.
const MIN_READ_BUF_CAPACITY: usize = 4096;
/// Payloads at or above this size stream into a dedicated exact-sized `Vec<u8>`
/// outside `read_buf` so multi-MiB frames never trigger doubling reallocs or slab pinning.
const LARGE_PAYLOAD_THRESHOLD: usize = 64 * 1024;
/// Initial capacity of `flattened_writes` so `split().freeze()` never snaps back to 64 B.
const FLATTENED_WRITES_CAPACITY: usize = 64 * 1024;

struct PendingFrame {
    sid: u64,
    length: usize,
    reply: Option<Subject>,
    subject: Subject,
    headers: Option<HeaderMap>,
    status: Option<StatusCode>,
    description: Option<String>,
    payload: Vec<u8>,
    payload_len: usize,
}

/// Supertrait enabling trait object for containing both TLS and non TLS `TcpStream` connection.
pub(crate) trait AsyncReadWrite: AsyncWrite + AsyncRead + Send + Unpin {}

/// Blanked implementation that applies to both TLS and non-TLS `TcpStream`.
impl<T> AsyncReadWrite for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

/// An enum representing the state of the connection.
#[derive(Debug, Eq, PartialEq, Clone)]
pub enum State {
    Pending,
    Connected,
    Disconnected,
}

#[derive(Debug, Eq, PartialEq, Clone)]
pub enum ShouldFlush {
    /// Write buffers are empty, but the connection hasn't been flushed yet
    Yes,
    /// The connection hasn't been flushed yet, but write buffers aren't empty
    May,
    /// Flushing would just be a no-op
    No,
}

impl Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            State::Pending => write!(f, "pending"),
            State::Connected => write!(f, "connected"),
            State::Disconnected => write!(f, "disconnected"),
        }
    }
}

/// A framed connection
pub(crate) struct Connection {
    pub(crate) stream: Box<dyn AsyncReadWrite>,
    read_buf: BytesMut,
    read_buffer_capacity: usize,
    read_buf_slab_capacity: usize,
    pending_frame: Option<PendingFrame>,
    write_buf: VecDeque<Bytes>,
    write_buf_len: usize,
    flattened_writes: BytesMut,
    can_flush: bool,
    statistics: Arc<Statistics>,
}

/// Internal representation of the connection.
/// Holds connection with NATS Server and communicates with `Client` via channels.
impl Connection {
    pub(crate) fn new(
        stream: Box<dyn AsyncReadWrite>,
        read_buffer_capacity: usize,
        statistics: Arc<Statistics>,
    ) -> Self {
        let read_buffer_capacity = read_buffer_capacity.max(MIN_READ_BUF_CAPACITY);
        let read_buf = BytesMut::with_capacity(read_buffer_capacity);
        let read_buf_slab_capacity = read_buf.capacity();
        Self {
            stream,
            read_buf,
            read_buffer_capacity,
            read_buf_slab_capacity,
            pending_frame: None,
            write_buf: VecDeque::new(),
            write_buf_len: 0,
            flattened_writes: BytesMut::with_capacity(FLATTENED_WRITES_CAPACITY),
            can_flush: false,
            statistics,
        }
    }

    /// Returns `true` if no more calls to [`Self::enqueue_write_op`] _should_ be made.
    pub(crate) fn is_write_buf_full(&self) -> bool {
        self.write_buf_len >= SOFT_WRITE_BUF_LIMIT
    }

    /// Returns `true` if [`Self::poll_flush`] should be polled.
    pub(crate) fn should_flush(&self) -> ShouldFlush {
        match (
            self.can_flush,
            self.write_buf.is_empty() && self.flattened_writes.is_empty(),
        ) {
            (true, true) => ShouldFlush::Yes,
            (true, false) => ShouldFlush::May,
            (false, _) => ShouldFlush::No,
        }
    }

    /// Attempts to read a server operation from the read buffer.
    /// Returns `None` if there is not enough data to parse an entire operation.
    pub(crate) fn try_read_op(&mut self) -> Result<Option<ServerOp>, io::Error> {
        let len = match memchr::memmem::find(&self.read_buf, b"\r\n") {
            Some(len) => len,
            None => return Ok(None),
        };

        if self.read_buf.starts_with(b"+OK") {
            self.read_buf.advance(len + 2);
            trace!("read operation: OK");
            return Ok(Some(ServerOp::Ok));
        }

        if self.read_buf.starts_with(b"PING") {
            self.read_buf.advance(len + 2);
            trace!("read operation: PING");
            return Ok(Some(ServerOp::Ping));
        }

        if self.read_buf.starts_with(b"PONG") {
            self.read_buf.advance(len + 2);
            trace!("read operation: PONG");
            return Ok(Some(ServerOp::Pong));
        }

        if self.read_buf.starts_with(b"-ERR") {
            let description = self.read_buf.get(5..len).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "no message after -ERR")
            })?;
            let description = str::from_utf8(description)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?
                .trim_matches('\'')
                .to_owned();

            self.read_buf.advance(len + 2);
            trace!(error = %description, "read operation: ERR");
            return Ok(Some(ServerOp::Error(ServerError::new(description))));
        }

        if self.read_buf.starts_with(b"INFO ") {
            let info = serde_json::from_slice(&self.read_buf[4..len])
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;

            self.read_buf.advance(len + 2);
            trace!(?info, "read operation: INFO");
            return Ok(Some(ServerOp::Info(Box::new(info))));
        }

        if self.read_buf.starts_with(b"MSG ") {
            let line = str::from_utf8(&self.read_buf[4..len])
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
            let mut args = line.split(' ').filter(|s| !s.is_empty());

            // Parse the operation syntax: MSG <subject> <sid> [reply-to] <#bytes>
            let (subject, sid, reply_to, payload_len) = match (
                args.next(),
                args.next(),
                args.next(),
                args.next(),
                args.next(),
            ) {
                (Some(subject), Some(sid), Some(reply_to), Some(payload_len), None) => {
                    (subject, sid, Some(reply_to), payload_len)
                }
                (Some(subject), Some(sid), Some(payload_len), None, None) => {
                    (subject, sid, None, payload_len)
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid number of arguments after MSG",
                    ))
                }
            };

            let sid = sid
                .parse::<u64>()
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;

            // Parse the number of payload bytes.
            let payload_len = payload_len
                .parse::<usize>()
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;

            // Return early without advancing if there is not enough data read the entire
            // message
            let message_len = payload_len
                .checked_add(len + 4)
                .filter(|&total| total <= isize::MAX as usize)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "number of bytes after MSG is too large",
                    )
                })?;
            if message_len > self.read_buf.remaining() {
                if payload_len >= LARGE_PAYLOAD_THRESHOLD {
                    let length = payload_len
                        + reply_to.as_ref().map(|reply| reply.len()).unwrap_or(0)
                        + subject.len();
                    let subject = Subject::from(subject);
                    let reply = reply_to.map(Subject::from);
                    self.install_pending_frame(
                        sid,
                        length,
                        reply,
                        subject,
                        None,
                        None,
                        None,
                        payload_len,
                        len + 2,
                    )?;
                } else {
                    let need = message_len.saturating_sub(self.read_buf.len());
                    self.reserve_read_buf(need);
                }
                return Ok(None);
            }

            let length = payload_len
                + reply_to.as_ref().map(|reply| reply.len()).unwrap_or(0)
                + subject.len();

            let subject = Subject::from(subject);
            let reply = reply_to.map(Subject::from);

            self.read_buf.advance(len + 2);
            let payload = self.take_read_bytes(payload_len);
            self.read_buf.advance(2);

            trace!(
                subject = %subject,
                sid = %sid,
                reply = ?reply,
                payload_len = %payload_len,
                "read operation: MSG"
            );

            return Ok(Some(ServerOp::Message {
                sid,
                length,
                reply,
                headers: None,
                subject,
                payload,
                status: None,
                description: None,
            }));
        }

        if self.read_buf.starts_with(b"HMSG ") {
            // Extract whitespace-delimited arguments that come after "HMSG".
            let line = std::str::from_utf8(&self.read_buf[5..len])
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
            let mut args = line.split_whitespace().filter(|s| !s.is_empty());

            // <subject> <sid> [reply-to] <# header bytes><# total bytes>
            let (subject, sid, reply_to, header_len, total_len) = match (
                args.next(),
                args.next(),
                args.next(),
                args.next(),
                args.next(),
                args.next(),
            ) {
                (
                    Some(subject),
                    Some(sid),
                    Some(reply_to),
                    Some(header_len),
                    Some(total_len),
                    None,
                ) => (subject, sid, Some(reply_to), header_len, total_len),
                (Some(subject), Some(sid), Some(header_len), Some(total_len), None, None) => {
                    (subject, sid, None, header_len, total_len)
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid number of arguments after HMSG",
                    ))
                }
            };

            // Parse the subject ID.
            let sid = sid.parse::<u64>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot parse sid argument after HMSG",
                )
            })?;

            // Parse the number of header bytes.
            let header_len = header_len.parse::<usize>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot parse the number of header bytes argument after \
                     HMSG",
                )
            })?;

            // Parse the number of total bytes.
            let total_len = total_len.parse::<usize>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "cannot parse the number of bytes argument after HMSG",
                )
            })?;

            if total_len < header_len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "number of header bytes was greater than or equal to the \
                 total number of bytes after HMSG",
                ));
            }

            let payload_len = total_len - header_len;
            let message_len = total_len
                .checked_add(len + 4)
                .filter(|&total| total <= isize::MAX as usize)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "number of bytes after HMSG is too large",
                    )
                })?;
            if message_len > self.read_buf.remaining() {
                if payload_len >= LARGE_PAYLOAD_THRESHOLD {
                    let header_end = len + 2 + header_len;
                    if self.read_buf.remaining() < header_end {
                        let need = header_end
                            .saturating_sub(self.read_buf.len())
                            .min(LARGE_PAYLOAD_THRESHOLD);
                        self.reserve_read_buf(need);
                        return Ok(None);
                    }
                    let subject = Subject::from(subject);
                    let reply = reply_to.map(Subject::from);
                    let length =
                        reply.as_ref().map_or(0, |reply| reply.len()) + subject.len() + total_len;
                    // Copy the small header block into its own standalone buffer so shared
                    // HeaderName/HeaderValue slices never pin read_buf or a multi-MiB slab.
                    let header = Bytes::copy_from_slice(&self.read_buf[len + 2..header_end]);
                    let (status, description, headers) = parse_hmsg_headers(&header)?;
                    self.install_pending_frame(
                        sid,
                        length,
                        reply,
                        subject,
                        Some(headers),
                        status,
                        description,
                        payload_len,
                        header_end,
                    )?;
                } else {
                    let need = message_len
                        .saturating_sub(self.read_buf.len())
                        .min(LARGE_PAYLOAD_THRESHOLD.saturating_mul(2));
                    self.reserve_read_buf(need);
                }
                return Ok(None);
            }

            let subject = Subject::from(subject);
            let reply = reply_to.map(Subject::from);

            self.read_buf.advance(len + 2);
            let header = self.take_read_bytes(header_len);
            let payload = self.take_read_bytes(payload_len);
            self.read_buf.advance(2);

            let (status, description, headers) = parse_hmsg_headers(&header)?;

            trace!(
                subject = %subject,
                sid = %sid,
                reply = ?reply,
                header_len = %header_len,
                total_len = %total_len,
                status = ?status,
                description = ?description,
                "read operation: HMSG"
            );

            return Ok(Some(ServerOp::Message {
                length: reply.as_ref().map_or(0, |reply| reply.len()) + subject.len() + total_len,
                sid,
                reply,
                subject,
                headers: Some(headers),
                payload,
                status,
                description,
            }));
        }

        let buffer = self.read_buf.split_to(len + 2);
        let line = str::from_utf8(&buffer).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "unable to parse unknown input")
        })?;

        trace!(line = %line, "read operation: unknown");
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid server operation: '{line}'"),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn install_pending_frame(
        &mut self,
        sid: u64,
        length: usize,
        reply: Option<Subject>,
        subject: Subject,
        headers: Option<HeaderMap>,
        status: Option<StatusCode>,
        description: Option<String>,
        payload_len: usize,
        header_advance: usize,
    ) -> io::Result<()> {
        let mut payload = Vec::new();
        payload.try_reserve_exact(payload_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "message payload size cannot be allocated",
            )
        })?;
        self.read_buf.advance(header_advance);
        let take = self.read_buf.len().min(payload_len);
        if take > 0 {
            payload.extend_from_slice(&self.read_buf[..take]);
            self.read_buf.advance(take);
        }
        self.pending_frame = Some(PendingFrame {
            sid,
            length,
            reply,
            subject,
            headers,
            status,
            description,
            payload,
            payload_len,
        });
        Ok(())
    }

    fn reset_read_buf(&mut self) {
        self.read_buf = BytesMut::with_capacity(self.read_buffer_capacity);
        self.read_buf_slab_capacity = self.read_buf.capacity();
    }

    fn reserve_read_buf(&mut self, additional: usize) {
        let old_cap = self.read_buf.capacity();
        self.read_buf.reserve(additional);
        let new_cap = self.read_buf.capacity();
        if new_cap != old_cap {
            self.read_buf_slab_capacity = self.read_buf_slab_capacity.max(new_cap);
        }
    }

    fn take_read_bytes(&mut self, len: usize) -> Bytes {
        if len == 0 {
            return Bytes::new();
        }
        // Detach small or disproportionate slices so callers retaining decoded Bytes
        // or HeaderMap values never pin the entire read_buf slab, while keeping
        // read_buf uniquely owned for O(1) in-place reclamation.
        let slab = self.read_buf_slab_capacity.max(self.read_buf.capacity());
        if len <= WRITE_FLATTEN_THRESHOLD || len.saturating_mul(2) < slab {
            let detached = Bytes::copy_from_slice(&self.read_buf[..len]);
            self.read_buf.advance(len);
            detached
        } else {
            self.read_buf.split_to(len).freeze()
        }
    }

    fn ensure_read_capacity(&mut self) {
        let target = self.read_buffer_capacity;
        let min_spare = target / 4;
        if self.read_buf.is_empty() {
            let reset = self.read_buf.capacity() > target
                || self.read_buf.try_reclaim(target.saturating_add(1))
                || (self.read_buf.capacity() < target
                    && !self.read_buf.try_reclaim(target)
                    && self.read_buf.capacity() < min_spare);
            if reset {
                self.reset_read_buf();
            }
            return;
        }
        let spare = self.read_buf.capacity() - self.read_buf.len();
        if spare == 0 {
            self.reserve_read_buf(min_spare);
        } else if spare < min_spare && self.read_buf.capacity() < target {
            let needed = target.saturating_sub(self.read_buf.len());
            if !self.read_buf.try_reclaim(needed) && self.read_buf.capacity() < min_spare {
                self.reserve_read_buf(needed);
            }
        }
    }

    fn poll_pending_frame(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<ServerOp>>> {
        loop {
            let remaining = {
                let pending = self
                    .pending_frame
                    .as_ref()
                    .expect("pending_frame checked by caller");
                pending.payload_len - pending.payload.len()
            };

            if remaining > 0 {
                let pending = self
                    .pending_frame
                    .as_mut()
                    .expect("pending_frame checked by caller");
                let mut limited = (&mut pending.payload).limit(remaining);
                let read = self.stream.read_buf(&mut limited);
                tokio::pin!(read);
                match read.poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(0)) => {
                        self.pending_frame = None;
                        return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.statistics.in_bytes.add(n as u64, Ordering::Relaxed);
                        continue;
                    }
                    Poll::Ready(Err(err)) => {
                        self.pending_frame = None;
                        return Poll::Ready(Err(err));
                    }
                }
            }

            if self.read_buf.len() < 2 {
                self.ensure_read_capacity();
                let read = self.stream.read_buf(&mut self.read_buf);
                tokio::pin!(read);
                match read.poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(0)) => {
                        self.pending_frame = None;
                        return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.statistics.in_bytes.add(n as u64, Ordering::Relaxed);
                        continue;
                    }
                    Poll::Ready(Err(err)) => {
                        self.pending_frame = None;
                        return Poll::Ready(Err(err));
                    }
                }
            }

            if &self.read_buf[..2] != b"\r\n" {
                self.pending_frame = None;
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "missing trailing CRLF after message payload",
                )));
            }
            self.read_buf.advance(2);

            let pending = self
                .pending_frame
                .take()
                .expect("pending_frame checked by caller");
            let op = ServerOp::Message {
                sid: pending.sid,
                length: pending.length,
                reply: pending.reply,
                subject: pending.subject,
                headers: pending.headers,
                payload: Bytes::from(pending.payload),
                status: pending.status,
                description: pending.description,
            };
            trace!(?op, "read operation completed");
            return Poll::Ready(Ok(Some(op)));
        }
    }

    pub(crate) fn read_op(&mut self) -> impl Future<Output = io::Result<Option<ServerOp>>> + '_ {
        future::poll_fn(|cx| self.poll_read_op(cx))
    }

    // TODO: do we want an custom error here?
    /// Read a server operation from read buffer.
    /// Blocks until an operation ca be parsed.
    pub(crate) fn poll_read_op(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Option<ServerOp>>> {
        loop {
            if self.pending_frame.is_some() {
                return self.poll_pending_frame(cx);
            }

            if let Some(op) = self.try_read_op()? {
                trace!(?op, "read operation completed");
                return Poll::Ready(Ok(Some(op)));
            }

            if self.pending_frame.is_some() {
                continue;
            }

            self.ensure_read_capacity();
            let read_buf = self.stream.read_buf(&mut self.read_buf);
            tokio::pin!(read_buf);
            return match read_buf.poll(cx) {
                Poll::Pending => {
                    trace!("read operation pending");
                    Poll::Pending
                }
                Poll::Ready(Ok(0)) if self.read_buf.is_empty() => {
                    trace!("read operation: empty buffer");
                    Poll::Ready(Ok(None))
                }
                Poll::Ready(Ok(0)) => {
                    trace!("read operation: connection reset");
                    Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
                }
                Poll::Ready(Ok(n)) => {
                    self.statistics.in_bytes.add(n as u64, Ordering::Relaxed);
                    trace!(bytes = %n, "read operation: received bytes");
                    continue;
                }
                Poll::Ready(Err(err)) => {
                    trace!(error = %err, "read operation: error");
                    Poll::Ready(Err(err))
                }
            };
        }
    }

    pub(crate) async fn easy_write_and_flush<'a>(
        &mut self,
        items: impl Iterator<Item = &'a ClientOp>,
    ) -> io::Result<()> {
        for item in items {
            self.enqueue_write_op(item);
        }

        future::poll_fn(|cx| self.poll_write(cx)).await?;
        future::poll_fn(|cx| self.poll_flush(cx)).await?;
        Ok(())
    }

    /// Writes one PUB or HPUB, taking the payload so a payload built from a `Vec` is
    /// copied or queued as it is, never promoted to a shared buffer by a clone.
    pub(crate) fn enqueue_publish(
        &mut self,
        subject: &Subject,
        payload: Bytes,
        respond: Option<&Subject>,
        headers: Option<&HeaderMap>,
    ) {
        self.enqueue_publish_target(subject, payload, respond.map(ReplyTarget::Subject), headers);
    }

    /// Writes one PUB or HPUB whose reply subject is `reply_prefix` followed by a hex token,
    /// formatting directly into the write buffer without allocating a reply `Subject`.
    pub(crate) fn enqueue_publish_with_reply_token(
        &mut self,
        subject: &Subject,
        payload: Bytes,
        reply_prefix: &str,
        reply_token: u64,
        headers: Option<&HeaderMap>,
    ) {
        self.enqueue_publish_target(
            subject,
            payload,
            Some(ReplyTarget::Token {
                prefix: reply_prefix,
                token: reply_token,
            }),
            headers,
        );
    }

    fn enqueue_publish_target(
        &mut self,
        subject: &Subject,
        payload: Bytes,
        respond: Option<ReplyTarget<'_>>,
        headers: Option<&HeaderMap>,
    ) {
        let before = self.flattened_writes.len();
        // The operation line and the headers go straight into the flattened tail,
        // which always follows every queued buffer, so order holds.
        let verb = encode_head(
            &mut self.flattened_writes,
            subject,
            payload.len(),
            respond,
            headers,
        );
        self.write_buf_len += self.flattened_writes.len() - before;
        let payload_len = payload.len();
        self.write(payload);
        self.write("\r\n");

        trace!(
            verb = %verb,
            subject = %subject,
            reply = ?respond,
            headers = ?headers,
            payload_len = %payload_len,
            "write operation: PUB"
        );
    }

    /// Writes a run of publish operations a [`crate::Batch`] already encoded.
    pub(crate) fn write_encoded(&mut self, wire: Bytes) {
        self.write(wire);
    }

    /// Writes a client operation to the write buffer.
    pub(crate) fn enqueue_write_op(&mut self, item: &ClientOp) {
        macro_rules! small_write {
            ($dst:expr) => {
                write!(self.small_write(), $dst).expect("do small write to Connection");
            };
        }

        match item {
            ClientOp::Connect(connect_info) => {
                let json = serde_json::to_vec(&connect_info).expect("serialize `ConnectInfo`");

                self.write("CONNECT ");
                self.write(json);
                self.write("\r\n");
                trace!(?connect_info, "write operation: CONNECT");
            }
            ClientOp::Subscribe {
                sid,
                subject,
                queue_group,
            } => {
                match queue_group {
                    Some(queue_group) => {
                        small_write!("SUB {subject} {queue_group} {sid}\r\n");
                    }
                    None => {
                        small_write!("SUB {subject} {sid}\r\n");
                    }
                }

                trace!(
                    subject = %subject,
                    sid = %sid,
                    queue_group = ?queue_group,
                    "write operation: SUB"
                );
            }

            ClientOp::Unsubscribe { sid, max } => {
                match max {
                    Some(max) => {
                        small_write!("UNSUB {sid} {max}\r\n");
                    }
                    None => {
                        small_write!("UNSUB {sid}\r\n");
                    }
                }

                trace!(
                    sid = %sid,
                    max = ?max,
                    "write operation: UNSUB"
                );
            }
            ClientOp::Ping => {
                self.write("PING\r\n");
                trace!("write operation: PING");
            }
            ClientOp::Pong => {
                self.write("PONG\r\n");
                trace!("write operation: PONG");
            }
        }
    }

    /// Write the internal buffers into the write stream
    ///
    /// Returns one of the following:
    ///
    /// * `Poll::Pending` means that we weren't able to fully empty
    ///   the internal buffers. Compared to [`AsyncWrite::poll_write`],
    ///   this implementation may do a partial write before yielding.
    /// * `Poll::Ready(Ok())` means that the internal write buffers have
    ///   been emptied or were already empty.
    /// * `Poll::Ready(Err(err))` means that writing to the stream failed.
    ///   Compared to [`AsyncWrite::poll_write`], this implementation
    ///   may do a partial write before failing.
    pub(crate) fn poll_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.stream.is_write_vectored() {
            self.poll_write_sequential(cx)
        } else {
            self.poll_write_vectored(cx)
        }
    }

    /// Write the internal buffers into the write stream using sequential write operations
    ///
    /// Writes one chunk at a time. Less efficient.
    fn poll_write_sequential(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            let buf = match self.write_buf.front() {
                Some(buf) => &**buf,
                None if !self.flattened_writes.is_empty() => &self.flattened_writes,
                None => return Poll::Ready(Ok(())),
            };

            debug_assert!(!buf.is_empty());

            match Pin::new(&mut self.stream).poll_write(cx, buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "write zero bytes",
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    self.statistics.out_bytes.add(n as u64, Ordering::Relaxed);
                    self.write_buf_len -= n;
                    self.can_flush = true;

                    match self.write_buf.front_mut() {
                        Some(buf) if n < buf.len() => {
                            buf.advance(n);
                        }
                        Some(_buf) => {
                            self.write_buf.pop_front();
                        }
                        None => {
                            self.flattened_writes.advance(n);
                            if self.flattened_writes.is_empty()
                                && self.flattened_writes.try_reclaim(SOFT_WRITE_BUF_LIMIT + 1)
                            {
                                self.flattened_writes =
                                    BytesMut::with_capacity(FLATTENED_WRITES_CAPACITY);
                            }
                        }
                    }
                    continue;
                }
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            }
        }
    }
    /// Write the internal buffers into the write stream using vectored write operations
    ///
    /// Writes [`WRITE_VECTORED_CHUNKS`] at a time. More efficient _if_
    /// the underlying writer supports it.
    fn poll_write_vectored(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        'outer: loop {
            let mut writes = [IoSlice::new(b""); WRITE_VECTORED_CHUNKS];
            let mut writes_len = 0;

            self.write_buf
                .iter()
                .take(WRITE_VECTORED_CHUNKS)
                .enumerate()
                .for_each(|(i, buf)| {
                    writes[i] = IoSlice::new(buf);
                    writes_len += 1;
                });

            if writes_len < WRITE_VECTORED_CHUNKS && !self.flattened_writes.is_empty() {
                writes[writes_len] = IoSlice::new(&self.flattened_writes);
                writes_len += 1;
            }

            if writes_len == 0 {
                return Poll::Ready(Ok(()));
            }

            match Pin::new(&mut self.stream).poll_write_vectored(cx, &writes[..writes_len]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "write zero bytes",
                    )));
                }
                Poll::Ready(Ok(mut n)) => {
                    self.statistics.out_bytes.add(n as u64, Ordering::Relaxed);
                    self.write_buf_len -= n;
                    self.can_flush = true;

                    while let Some(buf) = self.write_buf.front_mut() {
                        if n < buf.len() {
                            buf.advance(n);
                            continue 'outer;
                        }

                        n -= buf.len();
                        self.write_buf.pop_front();
                    }

                    self.flattened_writes.advance(n);
                    if self.flattened_writes.is_empty()
                        && self.flattened_writes.try_reclaim(SOFT_WRITE_BUF_LIMIT + 1)
                    {
                        self.flattened_writes = BytesMut::with_capacity(FLATTENED_WRITES_CAPACITY);
                    }
                }
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            }
        }
    }

    /// Write `buf` into the writes buffer
    ///
    /// If `buf` is smaller than [`WRITE_FLATTEN_THRESHOLD`]
    /// flattens it, otherwise appends it to the chunks queue.
    ///
    /// Empty `buf`s are a no-op.
    fn write(&mut self, buf: impl Into<Bytes>) {
        let buf = buf.into();
        if buf.is_empty() {
            return;
        }

        self.write_buf_len += buf.len();
        if buf.len() < WRITE_FLATTEN_THRESHOLD {
            self.flattened_writes.extend_from_slice(&buf);
        } else {
            if !self.flattened_writes.is_empty() {
                let buf = self.flattened_writes.split().freeze();
                self.write_buf.push_back(buf);
            }

            self.write_buf.push_back(buf);
        }
    }

    /// Obtain an [`fmt::Write`]r for the small writes buffer.
    fn small_write(&mut self) -> impl fmt::Write + '_ {
        struct Writer<'a> {
            this: &'a mut Connection,
        }

        impl fmt::Write for Writer<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.this.write_buf_len += s.len();
                self.this.flattened_writes.write_str(s)
            }
        }

        Writer { this: self }
    }

    /// Flush the write buffer, sending all pending data down the current write stream.
    ///
    /// no-op if the write stream didn't need to be flushed.
    pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.stream).poll_flush(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => {
                self.can_flush = false;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
        }
    }
}

#[cfg(feature = "websockets")]
#[pin_project]
pub(crate) struct WebSocketAdapter<T> {
    #[pin]
    pub(crate) inner: WebSocketStream<T>,
    pub(crate) read_buf: BytesMut,
}

#[cfg(feature = "websockets")]
impl<T> WebSocketAdapter<T> {
    pub(crate) fn new(inner: WebSocketStream<T>) -> Self {
        Self {
            inner,
            read_buf: BytesMut::new(),
        }
    }
}

#[cfg(feature = "websockets")]
impl<T> AsyncRead for WebSocketAdapter<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let mut this = self.project();

        loop {
            // If we have data in the read buffer, let's move it to the output buffer.
            if !this.read_buf.is_empty() {
                let len = std::cmp::min(buf.remaining(), this.read_buf.len());
                buf.put_slice(&this.read_buf.split_to(len));
                return Poll::Ready(Ok(()));
            }

            match this.inner.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(message))) => {
                    this.read_buf.extend_from_slice(message.as_payload());
                }
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(std::io::Error::other(e)));
                }
                Poll::Ready(None) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "WebSocket closed",
                    )));
                }
                Poll::Pending => {
                    return Poll::Pending;
                }
            }
        }
    }
}

#[cfg(feature = "websockets")]
impl<T> AsyncWrite for WebSocketAdapter<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let mut this = self.project();

        match this.inner.poll_ready_unpin(cx) {
            Poll::Ready(Ok(())) => match this
                .inner
                .start_send_unpin(tokio_websockets::Message::binary(buf.to_vec()))
            {
                Ok(()) => Poll::Ready(Ok(buf.len())),
                Err(e) => Poll::Ready(Err(std::io::Error::other(e))),
            },
            Poll::Ready(Err(e)) => Poll::Ready(Err(std::io::Error::other(e))),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.project()
            .inner
            .poll_flush_unpin(cx)
            .map_err(std::io::Error::other)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.project()
            .inner
            .poll_close_unpin(cx)
            .map_err(std::io::Error::other)
    }
}

fn parse_hmsg_headers(
    header: &Bytes,
) -> io::Result<(Option<StatusCode>, Option<String>, HeaderMap)> {
    let mut lines =
        lines(std::str::from_utf8(header).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "header isn't valid utf-8")
        })?)
        .peekable();
    let version_line = lines.next().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "no header version line found")
    })?;

    let version_line_suffix = version_line
        .strip_prefix("NATS/1.0")
        .map(str::trim)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "header version line does not begin with `NATS/1.0`",
            )
        })?;

    let (status, description) = version_line_suffix
        .split_once(' ')
        .map(|(status, description)| (status.trim(), description.trim()))
        .unwrap_or((version_line_suffix, ""));
    let status = if !status.is_empty() {
        Some(
            status
                .parse::<StatusCode>()
                .map_err(|_| std::io::Error::other("could not parse status parameter"))?,
        )
    } else {
        None
    };
    let description = if !description.is_empty() {
        Some(description.to_owned())
    } else {
        None
    };

    let mut headers = if lines.peek().is_some_and(|line| !line.is_empty()) {
        HeaderMap::with_capacity(4)
    } else {
        HeaderMap::new()
    };
    while let Some(line) = lines.next() {
        if line.is_empty() {
            continue;
        }

        let colon = memchr::memchr(b':', line.as_bytes());
        let (name, value) = colon
            .map(|at| (&line[..at], &line[at + 1..]))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "no header version line found")
            })?;

        let name = HeaderName::shared(header, name)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;

        // A value on one line shares the header bytes; one split over several lines is joined
        let value = value.trim_start();
        if !lines
            .peek()
            .is_some_and(|s| s.starts_with(char::is_whitespace))
        {
            headers.append(name, HeaderValue::shared(header, value.trim_end()));
            continue;
        }
        let mut value = value.to_owned();
        while let Some(v) = lines.next_if(|s| s.starts_with(char::is_whitespace)) {
            value.push_str(v);
        }
        value.truncate(value.trim_end().len());

        headers.append(name, value.into_header_value());
    }

    Ok((status, description, headers))
}

/// Splits header text into lines as `str::lines` does, finding each `\n` with memchr
fn lines(text: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(text).filter(|text| !text.is_empty());
    std::iter::from_fn(move || {
        let text = rest?;
        let Some(at) = memchr::memchr(b'\n', text.as_bytes()) else {
            rest = None;
            return Some(text);
        };
        rest = Some(&text[at + 1..]).filter(|text| !text.is_empty());
        let line = &text[..at];
        Some(line.strip_suffix('\r').unwrap_or(line))
    })
}

#[derive(Clone, Copy, Debug)]
enum ReplyTarget<'a> {
    Subject(&'a Subject),
    Token { prefix: &'a str, token: u64 },
}

fn write_hex_u64(buf: &mut BytesMut, mut value: u64) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut tmp = [0u8; 16];
    let mut pos = tmp.len();
    loop {
        pos -= 1;
        tmp[pos] = HEX[(value & 0xf) as usize];
        value >>= 4;
        if value == 0 {
            break;
        }
    }
    buf.extend_from_slice(&tmp[pos..]);
}

/// Encodes one publish operation, payload included, exactly as
/// [`Connection::enqueue_publish`] writes it.
pub(crate) fn encode_publish(
    buf: &mut BytesMut,
    subject: &Subject,
    payload: &[u8],
    respond: Option<&Subject>,
    headers: Option<&HeaderMap>,
) {
    encode_publish_slices(buf, subject, &[payload], payload.len(), respond, headers);
}

/// Encodes one publish operation whose payload is split across `parts` without
/// concatenating them into an intermediate buffer.
pub(crate) fn encode_publish_slices(
    buf: &mut BytesMut,
    subject: &Subject,
    parts: &[&[u8]],
    payload_len: usize,
    respond: Option<&Subject>,
    headers: Option<&HeaderMap>,
) {
    encode_head(
        buf,
        subject,
        payload_len,
        respond.map(ReplyTarget::Subject),
        headers,
    );
    buf.reserve(payload_len + 2);
    for part in parts {
        buf.extend_from_slice(part);
    }
    buf.extend_from_slice(b"\r\n");
}

/// Encodes the operation line of one publish and its headers, and returns its verb.
fn encode_head(
    buf: &mut BytesMut,
    subject: &Subject,
    payload_len: usize,
    respond: Option<ReplyTarget<'_>>,
    headers: Option<&HeaderMap>,
) -> &'static str {
    let headers = headers.filter(|headers| !headers.is_empty());
    let verb = if headers.is_some() { "HPUB" } else { "PUB" };
    buf.extend_from_slice(verb.as_bytes());
    buf.extend_from_slice(b" ");
    buf.extend_from_slice(subject.as_str().as_bytes());
    buf.extend_from_slice(b" ");
    if let Some(respond) = respond {
        match respond {
            ReplyTarget::Subject(subject) => buf.extend_from_slice(subject.as_str().as_bytes()),
            ReplyTarget::Token { prefix, token } => {
                buf.extend_from_slice(prefix.as_bytes());
                write_hex_u64(buf, token);
            }
        }
        buf.extend_from_slice(b" ");
    }
    match headers {
        Some(headers) => {
            let headers_len = headers.wire_len();
            write!(buf, "{headers_len} {}\r\n", headers_len + payload_len)
                .expect("write to a BytesMut");
            buf.reserve(headers_len);
            headers.write_to(buf);
        }
        None => {
            write!(buf, "{payload_len}\r\n").expect("write to a BytesMut");
        }
    }
    verb
}

#[cfg(test)]
mod read_op {
    use std::sync::Arc;

    use super::{lines, Connection};
    use crate::{HeaderMap, ServerError, ServerInfo, ServerOp, Statistics, StatusCode};
    use tokio::io::{self, AsyncWriteExt};

    #[test]
    fn header_lines_split_as_str_lines_does() {
        let texts = [
            "",
            "a",
            "a\n",
            "a\r\nb\r\n",
            "a\nb",
            "a\r",
            "a\r\r\n",
            "\n\n",
            "\r\n",
            "a\rb\n",
        ];
        for text in texts {
            assert_eq!(
                lines(text).collect::<Vec<_>>(),
                text.lines().collect::<Vec<_>>(),
                "{text:?}"
            );
        }
    }

    #[tokio::test]
    async fn ok() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"+OK\r\n").await.unwrap();
        let result = connection.read_op().await.unwrap();
        assert_eq!(result, Some(ServerOp::Ok));
    }

    #[tokio::test]
    async fn ping() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"PING\r\n").await.unwrap();
        let result = connection.read_op().await.unwrap();
        assert_eq!(result, Some(ServerOp::Ping));
    }

    #[tokio::test]
    async fn pong() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"PONG\r\n").await.unwrap();
        let result = connection.read_op().await.unwrap();
        assert_eq!(result, Some(ServerOp::Pong));
    }

    #[tokio::test]
    async fn info() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"INFO {}\r\n").await.unwrap();
        server.flush().await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(result, Some(ServerOp::Info(Box::default())));

        server
            .write_all(b"INFO { \"version\": \"1.0.0\" }\r\n")
            .await
            .unwrap();
        server.flush().await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Info(Box::new(ServerInfo {
                version: "1.0.0".into(),
                ..Default::default()
            })))
        );

        server
            .write_all(b"INFO { \"version\": \"1.0.0\", \"cluster\": \"test-cluster\" }\r\n")
            .await
            .unwrap();
        server.flush().await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Info(Box::new(ServerInfo {
                version: "1.0.0".into(),
                cluster: Some("test-cluster".into()),
                ..Default::default()
            })))
        );
    }

    #[tokio::test]
    async fn error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"INFO {}\r\n").await.unwrap();
        let result = connection.read_op().await.unwrap();
        assert_eq!(result, Some(ServerOp::Info(Box::default())));

        server
            .write_all(b"-ERR something went wrong\r\n")
            .await
            .unwrap();
        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Error(ServerError::Other(
                "something went wrong".into()
            )))
        );
    }

    #[tokio::test]
    async fn message_header_value_with_carriage_return() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(b"HMSG FOO.BAR 10 25 36\r\nNATS/1.0\r\nHeader: a\rb\r\n\r\nHello World\r\n")
            .await
            .unwrap();

        let result = connection.read_op().await.unwrap();

        let Some(ServerOp::Message { headers, .. }) = result else {
            panic!("expected a message, got {result:?}");
        };
        assert_eq!(headers.unwrap().get("Header").unwrap().as_str(), "a b");
    }

    #[tokio::test]
    async fn message_headers_trim_their_values_and_replace_a_lone_carriage_return() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(b"HMSG FOO.BAR 10 50 52\r\nNATS/1.0\r\nNats-Msg-Id:  a b  \r\n")
            .await
            .unwrap();
        server
            .write_all(b"X-Note: one\rtwo\r\n\r\nhi\r\n")
            .await
            .unwrap();

        let result = connection.read_op().await.unwrap();

        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 10,
                subject: "FOO.BAR".into(),
                reply: None,
                headers: Some(HeaderMap::from_iter([
                    (crate::header::NATS_MESSAGE_ID, "a b".parse().unwrap()),
                    ("X-Note".parse().unwrap(), "one two".parse().unwrap()),
                ])),
                payload: "hi".into(),
                status: None,
                description: None,
                length: 7 + 50 + 2,
            })
        );
    }

    #[tokio::test]
    async fn message() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(b"MSG FOO.BAR 9 11\r\nHello World\r\n")
            .await
            .unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 9,
                subject: "FOO.BAR".into(),
                reply: None,
                headers: None,
                payload: "Hello World".into(),
                status: None,
                description: None,
                length: 7 + 11,
            })
        );

        server
            .write_all(b"MSG FOO.BAR 9 INBOX.34 11\r\nHello World\r\n")
            .await
            .unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 9,
                subject: "FOO.BAR".into(),
                reply: Some("INBOX.34".into()),
                headers: None,
                payload: "Hello World".into(),
                status: None,
                description: None,
                length: 7 + 8 + 11,
            })
        );

        server
            .write_all(b"HMSG FOO.BAR 10 INBOX.35 23 34\r\n")
            .await
            .unwrap();
        server.write_all(b"NATS/1.0\r\n").await.unwrap();
        server.write_all(b"Header: X\r\n").await.unwrap();
        server.write_all(b"\r\n").await.unwrap();
        server.write_all(b"Hello World\r\n").await.unwrap();

        let result = connection.read_op().await.unwrap();

        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 10,
                subject: "FOO.BAR".into(),
                reply: Some("INBOX.35".into()),
                headers: Some(HeaderMap::from_iter([(
                    "Header".parse().unwrap(),
                    "X".parse().unwrap()
                )])),
                payload: "Hello World".into(),
                status: None,
                description: None,
                length: 7 + 8 + 34
            })
        );

        server
            .write_all(b"HMSG FOO.BAR 10 INBOX.35 23 34\r\n")
            .await
            .unwrap();
        server.write_all(b"NATS/1.0\r\n").await.unwrap();
        server.write_all(b"Header: Y\r\n").await.unwrap();
        server.write_all(b"\r\n").await.unwrap();
        server.write_all(b"Hello World\r\n").await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 10,
                subject: "FOO.BAR".into(),
                reply: Some("INBOX.35".into()),
                headers: Some(HeaderMap::from_iter([(
                    "Header".parse().unwrap(),
                    "Y".parse().unwrap()
                )])),
                payload: "Hello World".into(),
                status: None,
                description: None,
                length: 7 + 8 + 34,
            })
        );

        server
            .write_all(b"HMSG FOO.BAR 10 INBOX.35 28 28\r\n")
            .await
            .unwrap();
        server
            .write_all(b"NATS/1.0 404 No Messages\r\n")
            .await
            .unwrap();
        server.write_all(b"\r\n").await.unwrap();
        server.write_all(b"\r\n").await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 10,
                subject: "FOO.BAR".into(),
                reply: Some("INBOX.35".into()),
                headers: Some(HeaderMap::default()),
                payload: "".into(),
                status: Some(StatusCode::NOT_FOUND),
                description: Some("No Messages".to_string()),
                length: 7 + 8 + 28,
            })
        );

        server
            .write_all(b"MSG FOO.BAR 9 11\r\nHello Again\r\n")
            .await
            .unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 9,
                subject: "FOO.BAR".into(),
                reply: None,
                headers: None,
                payload: "Hello Again".into(),
                status: None,
                description: None,
                length: 7 + 11,
            })
        );
    }

    #[tokio::test]
    async fn unknown() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"ONE\r\n").await.unwrap();
        connection.read_op().await.unwrap_err();

        server.write_all(b"TWO\r\n").await.unwrap();
        connection.read_op().await.unwrap_err();

        server.write_all(b"PING\r\n").await.unwrap();
        connection.read_op().await.unwrap();

        server.write_all(b"THREE\r\n").await.unwrap();
        connection.read_op().await.unwrap_err();

        server
            .write_all(b"HMSG FOO.BAR 10 INBOX.35 28 28\r\n")
            .await
            .unwrap();
        server
            .write_all(b"NATS/1.0 404 No Messages\r\n")
            .await
            .unwrap();
        server.write_all(b"\r\n").await.unwrap();
        server.write_all(b"\r\n").await.unwrap();

        let result = connection.read_op().await.unwrap();
        assert_eq!(
            result,
            Some(ServerOp::Message {
                sid: 10,
                subject: "FOO.BAR".into(),
                reply: Some("INBOX.35".into()),
                headers: Some(HeaderMap::default()),
                payload: "".into(),
                status: Some(StatusCode::NOT_FOUND),
                description: Some("No Messages".to_string()),
                length: 7 + 8 + 28,
            })
        );

        server.write_all(b"FOUR\r\n").await.unwrap();
        connection.read_op().await.unwrap_err();

        server.write_all(b"PONG\r\n").await.unwrap();
        connection.read_op().await.unwrap();
    }

    // Regression for https://github.com/nats-io/nats.rs/issues/1572:
    // nats-server forwards arbitrary bytes in subjects (no UTF-8 enforcement),
    // so a publisher sending `balance.\xFF` reaches a `balance.*` subscriber.
    // The parser must surface an io::Error rather than panicking, otherwise the
    // ConnectionHandler task dies and the client never reconnects.
    #[tokio::test]
    async fn msg_with_non_utf8_subject_returns_error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"MSG balance.\xFF 1 2\r\n").await.unwrap();
        server.write_all(b"hi\r\n").await.unwrap();

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn hmsg_with_non_utf8_subject_returns_error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(b"HMSG balance.\xFF 1 12 14\r\n")
            .await
            .unwrap();
        server.write_all(b"NATS/1.0\r\n\r\nhi\r\n").await.unwrap();

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    // `-ERR` is followed by a message; a line that ends right after the
    // operation name is an error, not a server error with an empty message.
    #[tokio::test]
    async fn err_without_message_returns_error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server.write_all(b"-ERR\r\n").await.unwrap();

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    // The number of bytes after MSG or HMSG, plus the line itself, must fit
    // in a usize for the parser to wait for the whole message; a number it
    // cannot add up is an error.
    #[tokio::test]
    async fn msg_with_oversized_length_returns_error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(format!("MSG foo 1 {}\r\nhi\r\n", usize::MAX).as_bytes())
            .await
            .unwrap();

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn hmsg_with_oversized_length_returns_error() {
        let (stream, mut server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        server
            .write_all(format!("HMSG foo 1 12 {}\r\nNATS/1.0\r\n\r\nhi\r\n", usize::MAX).as_bytes())
            .await
            .unwrap();

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn large_msg_streams_without_growing_read_buf() {
        let (stream, mut server) = io::duplex(16 * 1024);
        let stats = Arc::new(Statistics::default());
        let mut connection = Connection::new(Box::new(stream), 8 * 1024, stats.clone());

        let payload: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
        let expected = payload.clone();
        let mut wire = format!("MSG BIG.DATA 7 {}\r\n", payload.len()).into_bytes();
        wire.extend_from_slice(&payload);
        wire.extend_from_slice(b"\r\nMSG SMALL 7 2\r\nok\r\n");
        let total_wire = wire.len() as u64;
        let writer = tokio::spawn(async move {
            for chunk in wire.chunks(11 * 1024) {
                server.write_all(chunk).await.unwrap();
            }
            server.flush().await.unwrap();
        });

        let first = connection.read_op().await.unwrap();
        let Some(ServerOp::Message {
            sid,
            subject,
            payload: got,
            length,
            ..
        }) = first
        else {
            panic!("expected large MSG, got {first:?}");
        };
        assert_eq!(sid, 7);
        assert_eq!(subject.as_str(), "BIG.DATA");
        assert_eq!(got.as_ref(), expected.as_slice());
        assert_eq!(length, "BIG.DATA".len() + expected.len());
        assert!(
            connection.read_buf.capacity() <= 8 * 1024,
            "read_buf bloated to {}",
            connection.read_buf.capacity()
        );

        let second = connection.read_op().await.unwrap();
        let Some(ServerOp::Message {
            subject,
            payload: small,
            ..
        }) = second
        else {
            panic!("expected pipelined small MSG, got {second:?}");
        };
        assert_eq!(subject.as_str(), "SMALL");
        assert_eq!(small.as_ref(), b"ok");
        assert_eq!(
            stats.in_bytes.load(std::sync::atomic::Ordering::Relaxed),
            total_wire
        );
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn large_hmsg_handles_split_headers_and_split_crlf() {
        let (stream, mut server) = io::duplex(8 * 1024);
        let mut connection =
            Connection::new(Box::new(stream), 8 * 1024, Arc::new(Statistics::default()));

        let headers = b"NATS/1.0\r\nX-Kind: blob\r\n\r\n";
        let payload = vec![0x5Au8; 128 * 1024];
        let total = headers.len() + payload.len();
        let expected = payload.clone();

        let writer = tokio::spawn(async move {
            let line = format!("HMSG EFS.BLOCK 3 INBOX.1 {} {}\r\n", headers.len(), total);
            server.write_all(line.as_bytes()).await.unwrap();
            server.write_all(&headers[..10]).await.unwrap();
            server.flush().await.unwrap();
            tokio::task::yield_now().await;
            server.write_all(&headers[10..]).await.unwrap();
            server.write_all(&payload[..1024]).await.unwrap();
            server.flush().await.unwrap();
            tokio::task::yield_now().await;
            for chunk in payload[1024..].chunks(13 * 1024) {
                server.write_all(chunk).await.unwrap();
            }
            // Split the trailing CRLF across two writes.
            server.write_all(b"\r").await.unwrap();
            server.flush().await.unwrap();
            tokio::task::yield_now().await;
            server.write_all(b"\n").await.unwrap();
            server.flush().await.unwrap();
        });

        let op = connection.read_op().await.unwrap();
        let Some(ServerOp::Message {
            sid,
            subject,
            reply,
            headers: got_headers,
            payload: got_payload,
            length,
            ..
        }) = op
        else {
            panic!("expected large HMSG, got {op:?}");
        };
        assert_eq!(sid, 3);
        assert_eq!(subject.as_str(), "EFS.BLOCK");
        assert_eq!(reply.as_deref(), Some("INBOX.1"));
        assert_eq!(got_headers.unwrap().get("X-Kind").unwrap().as_str(), "blob");
        assert_eq!(got_payload.as_ref(), expected.as_slice());
        assert_eq!(length, "EFS.BLOCK".len() + "INBOX.1".len() + total);
        assert!(
            connection.read_buf.capacity() <= 8 * 1024,
            "read_buf bloated to {}",
            connection.read_buf.capacity()
        );
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn large_msg_eof_and_bad_crlf_return_errors() {
        let (stream, mut server) = io::duplex(8 * 1024);
        let mut connection =
            Connection::new(Box::new(stream), 8 * 1024, Arc::new(Statistics::default()));

        server
            .write_all(b"MSG TRUNC 1 70000\r\npartial")
            .await
            .unwrap();
        drop(server);

        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);

        // EOF during trailing CRLF read after full payload.
        let (stream, mut server) = io::duplex(128 * 1024);
        let mut connection =
            Connection::new(Box::new(stream), 8 * 1024, Arc::new(Statistics::default()));
        let writer = tokio::spawn(async move {
            server
                .write_all(b"MSG TRUNC.CRLF 1 70000\r\n")
                .await
                .unwrap();
            server.write_all(&vec![b'a'; 70000]).await.unwrap();
            server.write_all(b"\r").await.unwrap();
        });
        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
        writer.await.unwrap();

        let (stream, mut server) = io::duplex(128 * 1024);
        let mut connection =
            Connection::new(Box::new(stream), 8 * 1024, Arc::new(Statistics::default()));
        let writer = tokio::spawn(async move {
            server.write_all(b"MSG BAD 1 70000\r\n").await.unwrap();
            server.write_all(&vec![b'a'; 70000]).await.unwrap();
            server.write_all(b"XX").await.unwrap();
        });
        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        writer.await.unwrap();

        // Malformed header on the large HMSG slow path.
        let (stream, mut server) = io::duplex(8 * 1024);
        let mut connection =
            Connection::new(Box::new(stream), 8 * 1024, Arc::new(Statistics::default()));
        server
            .write_all(b"HMSG BAD.HDR 1 12 70012\r\nBAD/1.0\r\n\r\n\r\n")
            .await
            .unwrap();
        let err = connection.read_op().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn oversized_isize_lengths_return_invalid_input_without_panicking() {
        let too_big = (isize::MAX as usize) + 1;
        for wire in [
            format!("MSG foo 1 {too_big}\r\n"),
            format!("HMSG foo 1 {too_big} {too_big}\r\n"),
            format!("HMSG foo 1 12 {too_big}\r\nNATS/1.0\r\n\r\n"),
        ] {
            let (stream, mut server) = io::duplex(128);
            let mut connection =
                Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
            server.write_all(wire.as_bytes()).await.unwrap();
            let err = connection.read_op().await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{wire:?}");
        }
    }

    #[tokio::test]
    async fn large_msg_already_holding_full_payload_and_partial_crlf() {
        // Test both 0 and 1 trailing CRLF bytes already in read_buf when entering pending_frame.
        for buffered_crlf in [0usize, 1] {
            let (stream, mut server) = io::duplex(256 * 1024);
            let mut connection = Connection::new(
                Box::new(stream),
                128 * 1024,
                Arc::new(Statistics::default()),
            );
            let payload = vec![b'z'; 70_000];
            let expected = payload.clone();

            let writer = tokio::spawn(async move {
                let mut first = format!("MSG EXACT 5 {}\r\n", payload.len()).into_bytes();
                first.extend_from_slice(&payload);
                if buffered_crlf == 1 {
                    first.push(b'\r');
                }
                server.write_all(&first).await.unwrap();
                server.flush().await.unwrap();
                tokio::task::yield_now().await;
                if buffered_crlf == 1 {
                    server.write_all(b"\n").await.unwrap();
                } else {
                    server.write_all(b"\r\n").await.unwrap();
                }
                server.flush().await.unwrap();
            });

            let op = connection.read_op().await.unwrap();
            let Some(ServerOp::Message { payload: got, .. }) = op else {
                panic!("expected MSG, got {op:?}");
            };
            assert_eq!(got.as_ref(), expected.as_slice());
            writer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn read_buf_reuses_4k_slab_without_thrashing_or_doubling() {
        let (stream, mut server) = io::duplex(8 * 1024);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
        let mut retained = Vec::new();
        for _ in 0..10 {
            server.write_all(b"MSG A 1 4\r\nping\r\n").await.unwrap();
            let Some(ServerOp::Message { payload, .. }) = connection.read_op().await.unwrap()
            else {
                panic!("expected MSG");
            };
            retained.push(payload);
        }
        // All 10 messages fit well inside the initial 4 KiB slab without abandoning it.
        let base_cap = connection.read_buf.capacity();
        assert!(
            base_cap >= 3500 && base_cap <= 4096,
            "unexpected 4k slab capacity after 10 small frames: {base_cap}"
        );
        drop(retained);
    }
}

#[cfg(test)]
mod write_op {
    use std::sync::Arc;

    use super::{encode_publish, Connection};
    use crate::{ClientOp, ConnectInfo, HeaderMap, Protocol, Statistics, Subject};
    use bytes::BytesMut;
    use tokio::io::{self, AsyncBufReadExt, AsyncReadExt, BufReader};

    async fn published(
        connection: &mut Connection,
        respond: Option<&str>,
        headers: Option<HeaderMap>,
    ) {
        let respond = respond.map(Subject::from);
        let subject = Subject::from("FOO.BAR");
        connection.enqueue_publish(
            &subject,
            "Hello World".into(),
            respond.as_ref(),
            headers.as_ref(),
        );
        connection
            .easy_write_and_flush(std::iter::empty())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn publish() {
        let (stream, server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        published(&mut connection, None, None).await;

        let mut buffer = String::new();
        let mut reader = BufReader::new(server);
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "PUB FOO.BAR 11\r\nHello World\r\n");

        published(&mut connection, Some("INBOX.67"), None).await;

        buffer.clear();
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "PUB FOO.BAR INBOX.67 11\r\nHello World\r\n");

        published(
            &mut connection,
            Some("INBOX.67"),
            Some(HeaderMap::from_iter([(
                "Header".parse().unwrap(),
                "X".parse().unwrap(),
            )])),
        )
        .await;

        buffer.clear();
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(
            buffer,
            "HPUB FOO.BAR INBOX.67 23 34\r\nNATS/1.0\r\nHeader: X\r\n\r\n"
        );
    }

    #[tokio::test]
    async fn an_encoded_publish_is_the_bytes_the_connection_writes() {
        let header = || HeaderMap::from_iter([("Header".parse().unwrap(), "X".parse().unwrap())]);
        let cases = [
            (None, None),
            (Some("INBOX.67"), None),
            (Some("INBOX.67"), Some(HeaderMap::new())),
            (None, Some(header())),
            (Some("INBOX.67"), Some(header())),
        ];
        for (respond, headers) in cases {
            let (stream, mut server) = io::duplex(1024);
            let mut connection =
                Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
            published(&mut connection, respond, headers.clone()).await;
            drop(connection);
            let mut written = Vec::new();
            server.read_to_end(&mut written).await.unwrap();

            let mut encoded = BytesMut::new();
            let respond = respond.map(Subject::from);
            let subject = Subject::from("FOO.BAR");
            let payload = b"Hello World";
            encode_publish(
                &mut encoded,
                &subject,
                payload,
                respond.as_ref(),
                headers.as_ref(),
            );

            assert_eq!(&encoded[..], &written[..]);
        }
    }

    #[tokio::test]
    async fn subscribe() {
        let (stream, server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        connection
            .easy_write_and_flush(
                [ClientOp::Subscribe {
                    sid: 11,
                    subject: "FOO.BAR".into(),
                    queue_group: None,
                }]
                .iter(),
            )
            .await
            .unwrap();

        let mut buffer = String::new();
        let mut reader = BufReader::new(server);
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "SUB FOO.BAR 11\r\n");

        connection
            .easy_write_and_flush(
                [ClientOp::Subscribe {
                    sid: 11,
                    subject: "FOO.BAR".into(),
                    queue_group: Some("QUEUE.GROUP".into()),
                }]
                .iter(),
            )
            .await
            .unwrap();

        buffer.clear();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "SUB FOO.BAR QUEUE.GROUP 11\r\n");
    }

    #[tokio::test]
    async fn unsubscribe() {
        let (stream, server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        connection
            .easy_write_and_flush([ClientOp::Unsubscribe { sid: 11, max: None }].iter())
            .await
            .unwrap();

        let mut buffer = String::new();
        let mut reader = BufReader::new(server);
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "UNSUB 11\r\n");

        connection
            .easy_write_and_flush(
                [ClientOp::Unsubscribe {
                    sid: 11,
                    max: Some(2),
                }]
                .iter(),
            )
            .await
            .unwrap();

        buffer.clear();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "UNSUB 11 2\r\n");
    }

    #[tokio::test]
    async fn ping() {
        let (stream, server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        let mut reader = BufReader::new(server);
        let mut buffer = String::new();

        connection
            .easy_write_and_flush([ClientOp::Ping].iter())
            .await
            .unwrap();

        reader.read_line(&mut buffer).await.unwrap();

        assert_eq!(buffer, "PING\r\n");
    }

    #[tokio::test]
    async fn pong() {
        let (stream, server) = io::duplex(128);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        let mut reader = BufReader::new(server);
        let mut buffer = String::new();

        connection
            .easy_write_and_flush([ClientOp::Pong].iter())
            .await
            .unwrap();

        reader.read_line(&mut buffer).await.unwrap();

        assert_eq!(buffer, "PONG\r\n");
    }

    #[tokio::test]
    async fn connect() {
        let (stream, server) = io::duplex(1024);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));

        let mut reader = BufReader::new(server);
        let mut buffer = String::new();

        connection
            .easy_write_and_flush(
                [ClientOp::Connect(ConnectInfo {
                    verbose: false,
                    pedantic: false,
                    user_jwt: None,
                    nkey: None,
                    signature: None,
                    name: None,
                    echo: false,
                    lang: "Rust".into(),
                    version: "1.0.0".into(),
                    protocol: Protocol::Dynamic,
                    tls_required: false,
                    user: None,
                    pass: None,
                    auth_token: None,
                    headers: false,
                    no_responders: false,
                })]
                .iter(),
            )
            .await
            .unwrap();

        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(
            buffer,
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"jwt\":null,\"nkey\":null,\"sig\":null,\"name\":null,\"echo\":false,\"lang\":\"Rust\",\"version\":\"1.0.0\",\"protocol\":1,\"tls_required\":false,\"user\":null,\"pass\":null,\"auth_token\":null,\"headers\":false,\"no_responders\":false}\r\n"
        );
    }

    #[tokio::test]
    async fn write_zero_returns_error_instead_of_spinning() {
        use std::io::IoSlice;
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        struct ZeroWriter {
            vectored: bool,
        }
        impl AsyncRead for ZeroWriter {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        impl AsyncWrite for ZeroWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(0))
            }
            fn poll_write_vectored(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _bufs: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(0))
            }
            fn is_write_vectored(&self) -> bool {
                self.vectored
            }
            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        for vectored in [false, true] {
            let mut connection = Connection::new(
                Box::new(ZeroWriter { vectored }),
                0,
                Arc::new(Statistics::default()),
            );
            let err = connection
                .easy_write_and_flush([ClientOp::Ping].iter())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::WriteZero);
        }
    }

    #[tokio::test]
    async fn flattened_writes_shrinks_after_large_burst() {
        let (stream, mut server) = io::duplex(1024 * 1024);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
        let subject = Subject::from("BURST");
        let payload = bytes::Bytes::from_static(&[b'x'; 2048]);
        // Enqueue > SOFT_WRITE_BUF_LIMIT (512 KiB) of small writes into flattened_writes.
        for _ in 0..300 {
            connection.enqueue_publish(&subject, payload.clone(), None, None);
        }
        assert!(connection.flattened_writes.capacity() > super::SOFT_WRITE_BUF_LIMIT);

        let reader = tokio::spawn(async move {
            let mut sink = Vec::new();
            server.read_to_end(&mut sink).await.unwrap();
            sink.len()
        });
        connection
            .easy_write_and_flush(std::iter::empty())
            .await
            .unwrap();
        assert_eq!(
            connection.flattened_writes.capacity(),
            super::FLATTENED_WRITES_CAPACITY
        );
        drop(connection);
        assert!(reader.await.unwrap() > super::SOFT_WRITE_BUF_LIMIT);
    }

    #[tokio::test]
    async fn publish_with_reply_token_encodes_hex_subject() {
        let (stream, server) = io::duplex(256);
        let mut connection = Connection::new(Box::new(stream), 0, Arc::new(Statistics::default()));
        let subject = Subject::from("SVC.CALL");
        connection.enqueue_publish_with_reply_token(
            &subject,
            bytes::Bytes::from_static(b"hi"),
            "_INBOX.abc.",
            0x1a2b,
            None,
        );
        connection
            .easy_write_and_flush(std::iter::empty())
            .await
            .unwrap();
        let mut reader = BufReader::new(server);
        let mut buffer = String::new();
        reader.read_line(&mut buffer).await.unwrap();
        reader.read_line(&mut buffer).await.unwrap();
        assert_eq!(buffer, "PUB SVC.CALL _INBOX.abc.1a2b 2\r\nhi\r\n");
    }

    #[test]
    fn encode_publish_slices_matches_encode_publish() {
        let subject = Subject::from("STREAM.DATA");
        let reply = Subject::from("_INBOX.r");
        let mut headers = HeaderMap::new();
        headers.insert("X-Part", "1");

        let mut single = BytesMut::new();
        encode_publish(
            &mut single,
            &subject,
            b"hello world!",
            Some(&reply),
            Some(&headers),
        );

        let mut sliced = BytesMut::new();
        super::encode_publish_slices(
            &mut sliced,
            &subject,
            &[b"hello ", b"world", b"!"],
            12,
            Some(&reply),
            Some(&headers),
        );
        assert_eq!(single, sliced);
    }

    #[test]
    fn small_msg_and_hmsg_do_not_pin_read_buf_slab() {
        use bytes::Buf;
        let (stream, _server) = io::duplex(1024);
        let cap = 256 * 1024;
        let mut connection =
            Connection::new(Box::new(stream), cap, Arc::new(Statistics::default()));
        // Advance close to the end of the slab so remaining capacity is small,
        // verifying take_read_bytes compares against the full slab rather than tail space.
        connection
            .read_buf
            .extend_from_slice(&vec![b'a'; cap - 32 * 1024]);
        connection.read_buf.advance(cap - 32 * 1024);

        let body = vec![b'x'; 20 * 1024];
        connection
            .read_buf
            .extend_from_slice(format!("MSG foo 1 {}\r\n", body.len()).as_bytes());
        connection.read_buf.extend_from_slice(&body);
        connection.read_buf.extend_from_slice(b"\r\n");
        let msg = connection.try_read_op().unwrap().unwrap();

        let raw_hdr = b"NATS/1.0\r\nX-Key: val\r\n\r\n";
        let small = b"hi";
        connection.read_buf.extend_from_slice(
            format!(
                "HMSG bar 2 {} {}\r\n",
                raw_hdr.len(),
                raw_hdr.len() + small.len()
            )
            .as_bytes(),
        );
        connection.read_buf.extend_from_slice(raw_hdr);
        connection.read_buf.extend_from_slice(small);
        connection.read_buf.extend_from_slice(b"\r\n");
        let hmsg = connection.try_read_op().unwrap().unwrap();

        assert!(connection.read_buf.is_empty());
        // Holding both decoded ops must not prevent read_buf from reclaiming its full slab in place.
        assert!(connection.read_buf.try_reclaim(cap));
        assert_eq!(connection.read_buf.capacity(), cap);
        drop((msg, hmsg));
    }

    #[test]
    fn read_buf_shrinks_back_to_target_after_growth() {
        use bytes::Buf;
        let (stream, _server) = io::duplex(1024);
        let cap = 256 * 1024;
        let mut connection =
            Connection::new(Box::new(stream), cap, Arc::new(Statistics::default()));
        connection.read_buf.reserve(cap * 2);
        assert!(connection.read_buf.capacity() >= cap * 2);
        connection.read_buf.extend_from_slice(&vec![0u8; cap]);
        connection.read_buf.advance(cap);
        assert!(connection.read_buf.is_empty());

        connection.ensure_read_capacity();
        assert_eq!(connection.read_buf.capacity(), cap);
    }

    #[test]
    fn empty_unique_read_buf_rewinds_before_next_large_frame() {
        let (stream, _server) = io::duplex(1024);
        let cap = 64 * 1024;
        let mut connection =
            Connection::new(Box::new(stream), cap, Arc::new(Statistics::default()));
        let first = vec![b'a'; 20 * 1024];
        connection
            .read_buf
            .extend_from_slice(format!("MSG a 1 {}\r\n", first.len()).as_bytes());
        connection.read_buf.extend_from_slice(&first);
        connection.read_buf.extend_from_slice(b"\r\n");
        let _ = connection.try_read_op().unwrap().unwrap();
        assert!(connection.read_buf.is_empty());

        connection.ensure_read_capacity();
        assert_eq!(connection.read_buf.capacity(), cap);

        let second = vec![b'b'; 50 * 1024];
        connection
            .read_buf
            .extend_from_slice(format!("MSG b 1 {}\r\n", second.len()).as_bytes());
        connection.read_buf.extend_from_slice(&second);
        connection.read_buf.extend_from_slice(b"\r\n");
        let _ = connection.try_read_op().unwrap().unwrap();
        assert_eq!(connection.read_buf_slab_capacity, cap);
    }

    #[test]
    fn partial_55k_frame_on_64k_read_buf_does_not_double() {
        let (stream, _server) = io::duplex(1024);
        let cap = 64 * 1024;
        let mut connection =
            Connection::new(Box::new(stream), cap, Arc::new(Statistics::default()));
        let payload_len = 55 * 1024;
        let header = format!("MSG a 1 {payload_len}\r\n");
        connection.read_buf.extend_from_slice(header.as_bytes());
        connection
            .read_buf
            .extend_from_slice(&vec![b'x'; 50 * 1024 - header.len()]);
        assert!(connection.try_read_op().unwrap().is_none());

        connection.ensure_read_capacity();
        assert_eq!(connection.read_buf.capacity(), cap);
        assert_eq!(connection.read_buf_slab_capacity, cap);

        let rest = payload_len - (50 * 1024 - header.len());
        connection.read_buf.extend_from_slice(&vec![b'x'; rest]);
        connection.read_buf.extend_from_slice(b"\r\n");
        let op = connection.try_read_op().unwrap().unwrap();
        assert!(
            matches!(op, crate::ServerOp::Message { payload, .. } if payload.len() == payload_len)
        );
        assert_eq!(connection.read_buf_slab_capacity, cap);
    }

    #[test]
    fn pipelined_tail_frame_in_oversized_slab_detaches_without_pinning() {
        use bytes::Buf;
        let (stream, _server) = io::duplex(1024);
        let cap = 64 * 1024;
        let mut connection =
            Connection::new(Box::new(stream), cap, Arc::new(Statistics::default()));
        connection.reserve_read_buf(512 * 1024);
        let oversized = connection.read_buf.capacity();
        assert!(oversized >= 512 * 1024);

        let body = vec![b'y'; 33 * 1024];
        let hdr = format!("MSG tail 1 {}\r\n", body.len());
        let pad = oversized - (hdr.len() + body.len() + 2);
        connection.read_buf.extend_from_slice(&vec![b'p'; pad]);
        connection.read_buf.advance(pad);
        connection.read_buf.extend_from_slice(hdr.as_bytes());
        connection.read_buf.extend_from_slice(&body);
        connection.read_buf.extend_from_slice(b"\r\n");

        let op = connection.try_read_op().unwrap().unwrap();
        assert!(connection.read_buf.is_empty());
        assert!(connection.read_buf.try_reclaim(oversized));
        connection.ensure_read_capacity();
        assert_eq!(connection.read_buf.capacity(), cap);
        drop(op);
    }

    #[test]
    fn msg_of_65535_bytes_reserves_trailing_crlf_without_doubling() {
        let (stream, _server) = io::duplex(1024);
        let mut connection =
            Connection::new(Box::new(stream), 4096, Arc::new(Statistics::default()));
        let payload_len = super::LARGE_PAYLOAD_THRESHOLD - 1;
        let hdr = format!("MSG big 1 {payload_len}\r\n");
        connection.read_buf.extend_from_slice(hdr.as_bytes());
        assert!(connection.try_read_op().unwrap().is_none());

        let reserved_cap = connection.read_buf.capacity();
        assert!(reserved_cap >= hdr.len() + payload_len + 2);
        connection
            .read_buf
            .extend_from_slice(&vec![b'z'; payload_len]);
        connection.read_buf.extend_from_slice(b"\r\n");
        assert_eq!(connection.read_buf.capacity(), reserved_cap);
        let op = connection.try_read_op().unwrap().unwrap();
        assert!(
            matches!(op, crate::ServerOp::Message { payload, .. } if payload.len() == payload_len)
        );
    }
}
