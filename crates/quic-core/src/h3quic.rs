//! Adapter that lets the `h3` crate drive HTTP/3 over a sans-IO
//! `quinn_proto::Connection`.
//!
//! There is no runtime here: every poll method inspects the connection state
//! directly and, when it would block, parks its waker in a shared list. The
//! owner of the connection wakes all parked tasks after feeding it new input
//! (datagrams, timeouts) and then re-runs the executor until it stalls.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes};
use h3::quic::{self, ConnectionErrorIncoming, StreamErrorIncoming, StreamId, WriteBuf};
use quinn_proto::{
    ClosedStream, ConnectionError, Dir, FinishError, ReadError, ReadableError, VarInt, WriteError,
};
use web_time::Instant;

pub struct ConnState {
    pub conn: quinn_proto::Connection,
    /// Set once the connection is lost; all pending operations fail with it.
    pub lost: Option<ConnectionError>,
    wakers: Vec<Waker>,
}

impl ConnState {
    pub fn wake_all(&mut self) {
        for w in self.wakers.drain(..) {
            w.wake();
        }
    }

    fn park(&mut self, cx: &Context<'_>) {
        self.wakers.push(cx.waker().clone());
    }
}

pub type Shared = Rc<RefCell<ConnState>>;

pub fn shared(conn: quinn_proto::Connection) -> Shared {
    Rc::new(RefCell::new(ConnState {
        conn,
        lost: None,
        wakers: Vec::new(),
    }))
}

fn conn_err(e: &ConnectionError) -> ConnectionErrorIncoming {
    match e {
        ConnectionError::ApplicationClosed(c) => ConnectionErrorIncoming::ApplicationClose {
            error_code: c.error_code.into_inner(),
        },
        ConnectionError::TimedOut => ConnectionErrorIncoming::Timeout,
        other => ConnectionErrorIncoming::Undefined(Arc::new(other.clone())),
    }
}

fn stream_conn_err(e: &ConnectionError) -> StreamErrorIncoming {
    StreamErrorIncoming::ConnectionErrorIncoming {
        connection_error: conn_err(e),
    }
}

fn closed_stream() -> StreamErrorIncoming {
    StreamErrorIncoming::Unknown(Box::new(ClosedStream::default()))
}

fn h3_id(id: quinn_proto::StreamId) -> StreamId {
    StreamId::try_from(VarInt::from(id).into_inner()).expect("valid stream id")
}

fn varint(v: u64) -> VarInt {
    VarInt::from_u64(v).unwrap_or(VarInt::MAX)
}

pub struct H3Conn {
    shared: Shared,
}

impl H3Conn {
    pub fn new(shared: Shared) -> Self {
        Self { shared }
    }

    fn poll_accept(
        &mut self,
        cx: &mut Context<'_>,
        dir: Dir,
    ) -> Poll<Result<quinn_proto::StreamId, ConnectionErrorIncoming>> {
        let mut s = self.shared.borrow_mut();
        if let Some(id) = s.conn.streams().accept(dir) {
            return Poll::Ready(Ok(id));
        }
        if let Some(e) = &s.lost {
            return Poll::Ready(Err(conn_err(e)));
        }
        s.park(cx);
        Poll::Pending
    }
}

impl quic::Connection<Bytes> for H3Conn {
    type RecvStream = RecvStream;
    type OpenStreams = Opener;

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        self.poll_accept(cx, Dir::Uni)
            .map_ok(|id| RecvStream::new(self.shared.clone(), id))
    }

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        self.poll_accept(cx, Dir::Bi)
            .map_ok(|id| BidiStream::new(self.shared.clone(), id))
    }

    fn opener(&self) -> Self::OpenStreams {
        Opener {
            shared: self.shared.clone(),
        }
    }
}

fn poll_open(
    shared: &Shared,
    cx: &mut Context<'_>,
    dir: Dir,
) -> Poll<Result<quinn_proto::StreamId, StreamErrorIncoming>> {
    let mut s = shared.borrow_mut();
    if let Some(e) = &s.lost {
        return Poll::Ready(Err(stream_conn_err(e)));
    }
    if let Some(id) = s.conn.streams().open(dir) {
        return Poll::Ready(Ok(id));
    }
    s.park(cx);
    Poll::Pending
}

fn close(shared: &Shared, code: h3::error::Code, reason: &[u8]) {
    let mut s = shared.borrow_mut();
    s.conn.close(
        Instant::now(),
        varint(code.value()),
        Bytes::copy_from_slice(reason),
    );
}

macro_rules! impl_open_streams {
    ($ty:ty) => {
        impl quic::OpenStreams<Bytes> for $ty {
            type BidiStream = BidiStream;
            type SendStream = SendStream;

            fn poll_open_bidi(
                &mut self,
                cx: &mut Context<'_>,
            ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
                poll_open(&self.shared, cx, Dir::Bi)
                    .map_ok(|id| BidiStream::new(self.shared.clone(), id))
            }

            fn poll_open_send(
                &mut self,
                cx: &mut Context<'_>,
            ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
                poll_open(&self.shared, cx, Dir::Uni)
                    .map_ok(|id| SendStream::new(self.shared.clone(), id))
            }

            fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
                close(&self.shared, code, reason)
            }
        }
    };
}

pub struct Opener {
    shared: Shared,
}

impl_open_streams!(H3Conn);
impl_open_streams!(Opener);

pub struct SendStream {
    shared: Shared,
    id: quinn_proto::StreamId,
    writing: Option<WriteBuf<Bytes>>,
}

impl SendStream {
    fn new(shared: Shared, id: quinn_proto::StreamId) -> Self {
        Self {
            shared,
            id,
            writing: None,
        }
    }
}

impl quic::SendStream<Bytes> for SendStream {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        let Some(buf) = self.writing.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let mut s = self.shared.borrow_mut();
        while buf.has_remaining() {
            if let Some(e) = &s.lost {
                return Poll::Ready(Err(stream_conn_err(e)));
            }
            match s.conn.send_stream(self.id).write(buf.chunk()) {
                Ok(n) => buf.advance(n),
                Err(WriteError::Blocked) => {
                    s.park(cx);
                    return Poll::Pending;
                }
                Err(WriteError::Stopped(code)) => {
                    return Poll::Ready(Err(StreamErrorIncoming::StreamTerminated {
                        error_code: code.into_inner(),
                    }))
                }
                Err(WriteError::ClosedStream) => return Poll::Ready(Err(closed_stream())),
            }
        }
        self.writing = None;
        Poll::Ready(Ok(()))
    }

    fn send_data<T: Into<WriteBuf<Bytes>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        if self.writing.is_some() {
            return Err(StreamErrorIncoming::Unknown(
                "send_data called while not ready".into(),
            ));
        }
        self.writing = Some(data.into());
        Ok(())
    }

    fn poll_finish(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        let mut s = self.shared.borrow_mut();
        Poll::Ready(match s.conn.send_stream(self.id).finish() {
            Ok(()) => Ok(()),
            Err(FinishError::Stopped(code)) => Err(StreamErrorIncoming::StreamTerminated {
                error_code: code.into_inner(),
            }),
            // Finishing twice (or after a reset) is harmless.
            Err(FinishError::ClosedStream) => Ok(()),
        })
    }

    fn reset(&mut self, reset_code: u64) {
        let mut s = self.shared.borrow_mut();
        let _ = s.conn.send_stream(self.id).reset(varint(reset_code));
    }

    fn send_id(&self) -> StreamId {
        h3_id(self.id)
    }
}

pub struct RecvStream {
    shared: Shared,
    id: quinn_proto::StreamId,
    done: bool,
}

impl RecvStream {
    fn new(shared: Shared, id: quinn_proto::StreamId) -> Self {
        Self {
            shared,
            id,
            done: false,
        }
    }
}

impl quic::RecvStream for RecvStream {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        if self.done {
            return Poll::Ready(Ok(None));
        }
        let mut guard = self.shared.borrow_mut();
        let s = &mut *guard;
        let mut stream = s.conn.recv_stream(self.id);
        let mut chunks = match stream.read(true) {
            Ok(chunks) => chunks,
            Err(ReadableError::ClosedStream) => {
                self.done = true;
                return Poll::Ready(Ok(None));
            }
            Err(ReadableError::IllegalOrderedRead) => {
                return Poll::Ready(Err(StreamErrorIncoming::Unknown(
                    "illegal ordered read".into(),
                )))
            }
        };
        let result = chunks.next(usize::MAX);
        let _ = chunks.finalize();
        match result {
            Ok(Some(chunk)) => Poll::Ready(Ok(Some(chunk.bytes))),
            Ok(None) => {
                self.done = true;
                Poll::Ready(Ok(None))
            }
            Err(ReadError::Reset(code)) => {
                self.done = true;
                Poll::Ready(Err(StreamErrorIncoming::StreamTerminated {
                    error_code: code.into_inner(),
                }))
            }
            Err(ReadError::Blocked) => {
                if let Some(e) = &s.lost {
                    return Poll::Ready(Err(stream_conn_err(e)));
                }
                s.park(cx);
                Poll::Pending
            }
        }
    }

    fn stop_sending(&mut self, error_code: u64) {
        let mut s = self.shared.borrow_mut();
        let _ = s.conn.recv_stream(self.id).stop(varint(error_code));
    }

    fn recv_id(&self) -> StreamId {
        h3_id(self.id)
    }
}

pub struct BidiStream {
    send: SendStream,
    recv: RecvStream,
}

impl BidiStream {
    fn new(shared: Shared, id: quinn_proto::StreamId) -> Self {
        Self {
            send: SendStream::new(shared.clone(), id),
            recv: RecvStream::new(shared, id),
        }
    }
}

impl quic::BidiStream<Bytes> for BidiStream {
    type SendStream = SendStream;
    type RecvStream = RecvStream;

    fn split(self) -> (Self::SendStream, Self::RecvStream) {
        (self.send, self.recv)
    }
}

impl quic::SendStream<Bytes> for BidiStream {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_ready(cx)
    }

    fn send_data<T: Into<WriteBuf<Bytes>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        self.send.send_data(data)
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_finish(cx)
    }

    fn reset(&mut self, reset_code: u64) {
        self.send.reset(reset_code)
    }

    fn send_id(&self) -> StreamId {
        self.send.send_id()
    }
}

impl quic::RecvStream for BidiStream {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        self.recv.poll_data(cx)
    }

    fn stop_sending(&mut self, error_code: u64) {
        self.recv.stop_sending(error_code)
    }

    fn recv_id(&self) -> StreamId {
        self.recv.recv_id()
    }
}
