//! Front end: streams and connection objects implementing the `h3::quic`
//! traits (`H3Stream`, `H3SendStream`, `H3RecvStream`, `Connection`,
//! `StreamOpener`) — design §6.
//!
//! Every method here is a **synchronous** `poll_*(cx)` that must never block:
//! bytes/handoffs are read through non-blocking channel `poll_recv`, terminals
//! through the race-free [`TerminalCell::poll`], and control commands are sent
//! over the unbounded control channel (`send`, never `try_send`). Correctness
//! rests on: exactly-once completion, first-writer-wins terminal cells, the
//! §5.1 sealing edge (a single byte/accept recheck after observing a terminal),
//! and producer-coalesced resume bits flipped only on the false→true edge.
#![allow(dead_code)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use tokio::sync::{mpsc, oneshot};

use h3::quic::{self, ConnectionErrorIncoming, StreamErrorIncoming, StreamId, WriteBuf};

use crate::buffer::{SendAccounting, TerminalCell, WriteCompletion, WriteOutcome};
use crate::driver::{BidiHandoff, ConnShared, DriverCommand, RecvHandoff, SendHandoff};
use crate::error::{internal_stream_error, ConnTerminal, RecvEnd, SendEnd};

/// Convert a worker `u64` stream id into the h3 [`StreamId`]. The worker only
/// ever allocates/admits valid QUIC varint ids, so this never fails.
fn stream_id(id: u64) -> StreamId {
    StreamId::try_from(id).expect("worker allocates only valid QUIC stream ids")
}

/// Map a published connection terminal to the stream-level h3 error used when a
/// stream operation is resolved by a connection close (§8.4).
fn conn_terminal_stream_err(term: &Arc<ConnTerminal>) -> StreamErrorIncoming {
    StreamErrorIncoming::ConnectionErrorIncoming {
        connection_error: term.to_h3(),
    }
}

/// Map a send terminal to the `poll_stopped` result: a peer `STOP_SENDING`
/// yields its code, a connection terminal is an error (§8.4).
fn stopped_result(end: &SendEnd) -> Result<Option<u64>, StreamErrorIncoming> {
    match end {
        SendEnd::Stopped { error_code } => Ok(Some(*error_code)),
        // `Reset` is always this adapter's own reset (a peer RESET_STREAM ends
        // the receive direction, not this one). The peer can no longer stop a
        // reset stream, so it resolves like a finished one, as quinn does.
        SendEnd::Reset { .. } => Ok(None),
        SendEnd::Conn(_) => Err(end.to_h3()),
    }
}

// ===================================================================
// Receive half
// ===================================================================

/// The `h3::quic::RecvStream` front-end half (§6). Drains the bounded byte
/// channel first, then reads the out-of-band terminal; a producer-coalesced
/// resume bit is flipped false→true when capacity is freed. `B` appears only in
/// the `cmd_tx` type — the received `Buf` is always [`Bytes`].
pub struct H3RecvStream<B: Buf> {
    id: u64,
    bytes: mpsc::Receiver<Bytes>,
    terminal: TerminalCell<RecvEnd>,
    resume: Arc<AtomicBool>,
    /// Shared worker "parked on a full byte channel" flag (SF-2). Gates
    /// `signal_resume` so a resume command+wake is only emitted when the worker
    /// had genuinely blocked, not on every consumed chunk.
    blocked: Arc<AtomicBool>,
    cmd_tx: mpsc::UnboundedSender<DriverCommand<B>>,
    /// A terminal has been observed and returned; `Drop` need not stop-send.
    terminal_seen: bool,
    /// A `StopSending` was already enqueued (explicitly or by a prior drop path).
    stop_sent: bool,
}

impl<B: Buf> H3RecvStream<B> {
    pub(crate) fn from_handoff(h: RecvHandoff<B>) -> Self {
        // Conversion succeeded: this stream object now owns drop cleanup (§6.2),
        // so disarm the handoff's fallback cleanup guard.
        h.cleanup.disarm();
        H3RecvStream {
            id: h.id,
            bytes: h.bytes,
            terminal: h.terminal,
            resume: h.resume,
            blocked: h.blocked,
            cmd_tx: h.cmd_tx,
            terminal_seen: false,
            stop_sent: false,
        }
    }

    /// Freed one byte-channel slot: nudge the worker **only** if it had genuinely
    /// parked on a full channel (SF-2). The outer `blocked.swap(false, AcqRel)`
    /// observes-and-clears the worker's Release-published park flag, so exactly
    /// one resume is emitted per park and a burst of frees after a single park
    /// cannot emit more than one. The inner `resume` bit preserves the existing
    /// producer-coalescing (§5.1) and pairs with the worker's clear in
    /// `drain_resumed`. Correctness > perf: the worker's capacity re-check under
    /// the same handshake guarantees it never parks with a slot already free, so
    /// this gate can never drop a genuine resume — at worst a spurious wake is
    /// elided when the worker never blocked.
    fn signal_resume(&self) {
        if self.blocked.swap(false, Ordering::AcqRel) && !self.resume.swap(true, Ordering::Relaxed)
        {
            let _ = self.cmd_tx.send(DriverCommand::RecvResume { id: self.id });
        }
    }

    /// Cache and map an observed terminal: `Fin` → `Ok(None)`, otherwise the
    /// stream error (§8.4).
    fn resolve_terminal(
        &mut self,
        end: RecvEnd,
    ) -> Poll<Result<Option<Bytes>, StreamErrorIncoming>> {
        self.terminal_seen = true;
        match end.to_h3() {
            None => Poll::Ready(Ok(None)),
            Some(err) => Poll::Ready(Err(err)),
        }
    }
}

impl<B: Buf> quic::RecvStream for H3RecvStream<B> {
    type Buf = Bytes;

    fn poll_data(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>> {
        // 1. Drain buffered bytes first.
        match self.bytes.poll_recv(cx) {
            Poll::Ready(Some(b)) => {
                self.signal_resume();
                Poll::Ready(Ok(Some(b)))
            }
            Poll::Ready(None) => {
                // Channel closed. The worker publishes the terminal *before*
                // dropping the byte sender (§5.1 sealing), so it must be present;
                // its absence is an adapter bug.
                match self.terminal.poll(cx) {
                    Poll::Ready(end) => self.resolve_terminal(end),
                    Poll::Pending => Poll::Ready(Err(internal_stream_error(
                        "recv byte channel closed without a published terminal",
                    ))),
                }
            }
            Poll::Pending => {
                // Channel open but empty: consult the out-of-band terminal.
                match self.terminal.poll(cx) {
                    Poll::Ready(end) => {
                        // Sealing-edge single recheck (M1): a byte may have raced
                        // in just before the terminal was observed — yield it
                        // first so accepted bytes are never truncated by EOF.
                        if let Poll::Ready(Some(b)) = self.bytes.poll_recv(cx) {
                            self.signal_resume();
                            return Poll::Ready(Ok(Some(b)));
                        }
                        self.resolve_terminal(end)
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }

    fn stop_sending(&mut self, error_code: u64) {
        self.stop_sent = true;
        let _ = self.cmd_tx.send(DriverCommand::StopSending {
            id: self.id,
            code: error_code,
        });
    }

    fn recv_id(&self) -> StreamId {
        stream_id(self.id)
    }
}

impl<B: Buf> Drop for H3RecvStream<B> {
    fn drop(&mut self) {
        // Normal local abandonment of an unread recv half → STOP_SENDING(0),
        // unless it was already stopped or has already ended (§6.2).
        if self.stop_sent || self.terminal_seen || self.terminal.get().is_some() {
            return;
        }
        let _ = self.cmd_tx.send(DriverCommand::StopSending {
            id: self.id,
            code: 0,
        });
    }
}

// ===================================================================
// Send half
// ===================================================================

/// The `h3::quic::SendStream` front-end half (§6). Follows the h3 single-slot
/// send contract: `send_data` stashes exactly one `WriteBuf`, `poll_ready`
/// flushes it through the worker and reports the recorded completion once, and
/// `poll_finish`/`reset` drive an idempotent finalization state machine.
pub struct H3SendStream<B: Buf> {
    id: u64,
    status: TerminalCell<SendEnd>,
    cmd_tx: mpsc::UnboundedSender<DriverCommand<B>>,
    /// The single pending `WriteBuf` awaiting a `poll_ready` flush.
    stash: Option<WriteBuf<B>>,
    /// Reusable per-stream write-completion cell (SF-3): each `Send` reuses this
    /// `Arc`-shared cell (a refcount bump) instead of allocating a `oneshot` per
    /// chunk. Completion is generation-guarded (set-if-current-generation).
    write_completion: WriteCompletion<SendEnd>,
    /// Generation of the in-flight `Send` awaiting completion, if any. `None`
    /// once the completion has been consumed (single-outstanding contract).
    send_gen: Option<u64>,
    /// Completion of the in-flight `Finish` (still a per-stream one-shot).
    finish_completion: Option<oneshot::Receiver<Result<(), SendEnd>>>,
    /// Retained `poll_finish` result, returned on every later poll.
    finish_result: Option<Result<(), SendEnd>>,
    /// A FIN/reset/terminal has been chosen: no further op may be enqueued.
    finalized: bool,
    /// A locally-issued `reset` terminal, visible immediately (the worker's
    /// `status` cell is only set asynchronously afterward).
    local_terminal: Option<SendEnd>,
    /// Shared aggregate send-byte accounting for cap admission (SF-6, §12 S3).
    /// `cap == None` (default) makes every reservation succeed immediately, so
    /// admission is a no-op beyond two relaxed atomics per write.
    send_accounting: Arc<SendAccounting>,
}

impl<B: Buf> H3SendStream<B> {
    pub(crate) fn from_handoff(h: SendHandoff<B>) -> Self {
        // Conversion succeeded: disarm the handoff fallback cleanup (§6.2).
        h.cleanup.disarm();
        H3SendStream {
            id: h.id,
            status: h.status,
            cmd_tx: h.cmd_tx,
            stash: None,
            write_completion: WriteCompletion::new(),
            send_gen: None,
            finish_completion: None,
            finish_result: None,
            finalized: false,
            local_terminal: None,
            send_accounting: h.send_accounting,
        }
    }

    /// The sticky send terminal visible right now: a local reset outranks the
    /// worker's `status` cell, which is consulted race-free (register + recheck).
    fn terminal_now(&self, cx: &mut Context<'_>) -> Option<SendEnd> {
        if let Some(end) = &self.local_terminal {
            return Some(end.clone());
        }
        match self.status.poll(cx) {
            Poll::Ready(end) => Some(end),
            Poll::Pending => None,
        }
    }

    /// The sticky send terminal without a context (for `Drop`).
    fn terminal_now_noctx(&self) -> Option<SendEnd> {
        self.local_terminal.clone().or_else(|| self.status.get())
    }

    /// Resolve a failed/cancelled completion through the sticky terminal, or an
    /// adapter-bug `InternalError` — never a bare cancel (§5.2 M3).
    fn sticky_or_internal(&self, cx: &mut Context<'_>, msg: &'static str) -> StreamErrorIncoming {
        match self.terminal_now(cx) {
            Some(end) => end.to_h3(),
            None => internal_stream_error(msg),
        }
    }

    /// The `poll_stopped` outcome visible right now, without registering a
    /// waker. A local reset outranks everything, as in
    /// [`terminal_now`](Self::terminal_now), so a peer `STOP_SENDING`
    /// published after it still yields `Ok(None)`; a recorded finish outranks
    /// a terminal published after it, so the result is sticky.
    fn stopped_now(&mut self) -> Option<Result<Option<u64>, StreamErrorIncoming>> {
        if let Some(end) = &self.local_terminal {
            return Some(stopped_result(end));
        }
        if self.finish_result.is_none() {
            // Non-registering read: the finish completion's waker belongs to
            // `poll_finish`. Recording the result here keeps `poll_finish`
            // returning the same value later.
            if let Some(rx) = self.finish_completion.as_mut() {
                match rx.try_recv() {
                    Ok(result) => {
                        self.finish_completion = None;
                        self.finish_result = Some(result);
                    }
                    Err(oneshot::error::TryRecvError::Empty) => {}
                    Err(oneshot::error::TryRecvError::Closed) => {
                        self.finish_completion = None;
                        let end = self.terminal_now_noctx().unwrap_or_else(|| {
                            SendEnd::Conn(Arc::new(ConnTerminal::Internal(
                                "finish completion cancelled without a terminal",
                            )))
                        });
                        self.finish_result = Some(Err(end));
                    }
                }
            }
        }
        match &self.finish_result {
            // The worker completes a finish once quiche accepts the FIN, not
            // once the peer acknowledges all data, which this crate cannot
            // observe. A STOP_SENDING that arrives between the two is
            // therefore reported as `Ok(None)` rather than `Ok(Some(code))`.
            Some(Ok(())) => Some(Ok(None)),
            Some(Err(end)) => Some(stopped_result(end)),
            None => self.status.get().map(|end| stopped_result(&end)),
        }
    }

    /// Test-only: the reusable write-completion cell's current generation,
    /// which advances exactly once per `poll_ready` flush (SF-3 / SC-004).
    #[cfg(test)]
    pub(crate) fn write_generation(&self) -> u64 {
        self.write_completion.generation()
    }

    /// Map a reusable-cell [`WriteOutcome`] (SF-3) to the `poll_ready` result,
    /// preserving the old per-write `oneshot` semantics exactly: a delivered
    /// `Result` is returned as-is; a `Cancelled` carrier (dropped without
    /// completing) resolves through the sticky terminal — never a bare cancel.
    fn resolve_write(
        &self,
        outcome: WriteOutcome<SendEnd>,
        cx: &mut Context<'_>,
    ) -> Result<(), StreamErrorIncoming> {
        match outcome {
            WriteOutcome::Done(result) => result.map_err(|e| e.to_h3()),
            WriteOutcome::Cancelled => {
                Err(self.sticky_or_internal(cx, "send completion cancelled without a terminal"))
            }
        }
    }

    /// Like [`sticky_or_internal`](Self::sticky_or_internal) but yields a
    /// [`SendEnd`] so the failure can be **retained** (e.g. as `finish_result`),
    /// ensuring a later poll returns the same error and never defaults to `Ok`.
    /// The `Internal` fallback is modeled as `SendEnd::Conn(Internal)`, which
    /// maps to the same `InternalError` as [`internal_stream_error`].
    fn sticky_send_end_or_internal(&self, cx: &mut Context<'_>, msg: &'static str) -> SendEnd {
        self.terminal_now(cx)
            .unwrap_or_else(|| SendEnd::Conn(Arc::new(ConnTerminal::Internal(msg))))
    }
}

impl<B: Buf> quic::SendStream<B> for H3SendStream<B> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        // (1) An in-flight write completion outranks everything: report it once.
        if let Some(generation) = self.send_gen {
            match self.write_completion.poll(generation, cx) {
                Poll::Ready(outcome) => {
                    self.send_gen = None;
                    return Poll::Ready(self.resolve_write(outcome, cx));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        // (2) A sticky terminal rejects idle or new work.
        if let Some(end) = self.terminal_now(cx) {
            return Poll::Ready(Err(end.to_h3()));
        }
        // (3) Nothing stashed → idle readiness fast path (§2.1).
        let buf = match self.stash.take() {
            None => return Poll::Ready(Ok(())),
            Some(buf) => buf,
        };
        // (4) Flush the stash as exactly one `Send`. First reserve the write's
        // bytes against the aggregate send-byte cap (SF-6). Under the default
        // unlimited config this always succeeds; a finite cap parks the write
        // (async backpressure) rather than dropping or reordering it (§12 S3).
        let bytes = buf.remaining();
        let permit = match self.send_accounting.try_reserve(bytes) {
            Some(permit) => permit,
            None => {
                // Over the cap. Register our waker BEFORE a final re-check so a
                // permit released between check and park is never missed (SF-2
                // lost-wake discipline). Re-stash the buffer so a later poll
                // retries this exact write in order (no data loss/reorder).
                self.send_accounting.register_waiter(self.id, cx.waker());
                match self.send_accounting.try_reserve(bytes) {
                    Some(permit) => permit,
                    None => {
                        self.stash = Some(buf);
                        return Poll::Pending;
                    }
                }
            }
        };
        // Admitted: we are no longer parked, so drop any waker we registered on a
        // prior over-cap poll (keeps the cap's waiter map bounded to genuinely
        // parked senders; no-op / lock-free under the default unlimited config).
        self.send_accounting.unregister_waiter(self.id);
        // Admitted: reuse the per-stream cell — begin a fresh generation (clears
        // any consumed prior slot — safe under the single-outstanding-write
        // contract) and hand the worker a completer stamped with it, instead of
        // allocating a `oneshot` per chunk (SF-3). The `permit` rides with the
        // command and releases the reserved bytes on the op's completion/drop.
        let generation = self.write_completion.begin();
        let done = self.write_completion.completer(generation);
        if self
            .cmd_tx
            .send(DriverCommand::Send {
                id: self.id,
                buf,
                done,
                permit: Some(permit),
            })
            .is_err()
        {
            // The dropped command's completer fires `Cancelled` into the cell,
            // but we resolve the failure directly via the sticky terminal here.
            return Poll::Ready(Err(
                self.sticky_or_internal(cx, "send channel closed without a terminal")
            ));
        }
        self.send_gen = Some(generation);
        match self.write_completion.poll(generation, cx) {
            Poll::Ready(outcome) => {
                self.send_gen = None;
                Poll::Ready(self.resolve_write(outcome, cx))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn send_data<T: Into<WriteBuf<B>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        if self.stash.is_some() {
            // The h3 contract requires a `poll_ready` flush between sends.
            return Err(internal_stream_error(
                "send_data called while a previous write is still pending poll_ready",
            ));
        }
        self.stash = Some(data.into());
        Ok(())
    }

    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        // Retained result: reuse it on every later poll (idempotent).
        if let Some(result) = &self.finish_result {
            return Poll::Ready(result.clone().map_err(|e| e.to_h3()));
        }
        // In-flight finish completion: poll before sticky status.
        if self.finish_completion.is_some() {
            match Pin::new(self.finish_completion.as_mut().unwrap()).poll(cx) {
                Poll::Ready(Ok(result)) => {
                    self.finish_completion = None;
                    self.finish_result = Some(result.clone());
                    return Poll::Ready(result.map_err(|e| e.to_h3()));
                }
                Poll::Ready(Err(_)) => {
                    self.finish_completion = None;
                    // Persist the failure so a later poll cannot default to Ok
                    // via the `finalized` branch below.
                    let end = self.sticky_send_end_or_internal(
                        cx,
                        "finish completion cancelled without a terminal",
                    );
                    self.finish_result = Some(Err(end.clone()));
                    return Poll::Ready(Err(end.to_h3()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        // Finalized by a prior `reset` (or a channel-closed finish): return the
        // sticky local terminal rather than enqueueing.
        if self.finalized {
            return Poll::Ready(match self.terminal_now(cx) {
                Some(end) => Err(end.to_h3()),
                None => Ok(()),
            });
        }
        // First finish: consult sticky status first.
        if let Some(end) = self.terminal_now(cx) {
            self.finalized = true;
            self.finish_result = Some(Err(end.clone()));
            return Poll::Ready(Err(end.to_h3()));
        }
        // Enqueue exactly one `Finish`.
        let (done_tx, done_rx) = oneshot::channel();
        self.finalized = true;
        if self
            .cmd_tx
            .send(DriverCommand::Finish {
                id: self.id,
                done: done_tx,
            })
            .is_err()
        {
            let end =
                self.sticky_send_end_or_internal(cx, "finish channel closed without a terminal");
            self.finish_result = Some(Err(end.clone()));
            return Poll::Ready(Err(end.to_h3()));
        }
        self.finish_completion = Some(done_rx);
        match Pin::new(self.finish_completion.as_mut().unwrap()).poll(cx) {
            Poll::Ready(Ok(result)) => {
                self.finish_completion = None;
                self.finish_result = Some(result.clone());
                Poll::Ready(result.map_err(|e| e.to_h3()))
            }
            Poll::Ready(Err(_)) => {
                self.finish_completion = None;
                let end = self.sticky_send_end_or_internal(
                    cx,
                    "finish completion cancelled without a terminal",
                );
                self.finish_result = Some(Err(end.clone()));
                Poll::Ready(Err(end.to_h3()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn reset(&mut self, reset_code: u64) {
        // One reset only; never overwrite an already-finalized direction (§6.2).
        if self.finalized {
            return;
        }
        self.finalized = true;
        // Don't mask a terminal the worker already published (peer STOP_SENDING
        // or connection close): only install the local reset when none exists
        // yet, so a conflicting poll reports the earlier peer code, not ours.
        if self.status.get().is_none() {
            self.local_terminal = Some(SendEnd::Reset {
                error_code: reset_code,
            });
        }
        // Does not drop an existing send/finish completion receiver (§5.3a).
        let _ = self.cmd_tx.send(DriverCommand::Reset {
            id: self.id,
            code: reset_code,
        });
    }

    fn poll_stopped(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<u64>, StreamErrorIncoming>> {
        if let Some(result) = self.stopped_now() {
            return Poll::Ready(result);
        }
        // Registered on the cell's watcher slot, so a `poll_ready` or
        // `poll_finish` waker on another context is neither replaced nor
        // replacing. The worker wakes this slot on a published send terminal
        // and on a completed finish; recheck after registering.
        self.status.register_watcher(cx.waker());
        match self.stopped_now() {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }

    fn send_id(&self) -> StreamId {
        stream_id(self.id)
    }
}

impl<B: Buf> Drop for H3SendStream<B> {
    fn drop(&mut self) {
        // A dropped send half is no longer a parked admission: unregister its
        // cap waiter so a cancelled stream cannot retain a waker until the next
        // release (bounds the cap guard's waiter memory; no-op under the default
        // unlimited config).
        self.send_accounting.unregister_waiter(self.id);
        // Graceful finish-on-drop for an unfinished send half (§6.2). A dropped
        // completion receiver is harmless: the worker's `reply.send` just fails.
        if self.finalized || self.terminal_now_noctx().is_some() {
            return;
        }
        self.finalized = true;
        let (done_tx, _done_rx) = oneshot::channel();
        let _ = self.cmd_tx.send(DriverCommand::Finish {
            id: self.id,
            done: done_tx,
        });
    }
}

// ===================================================================
// Bidirectional stream
// ===================================================================

/// A bidirectional stream: an `H3SendStream` + `H3RecvStream` that also
/// implements `BidiStream` so h3 can `split()` it into its two halves (§6).
pub struct H3Stream<B: Buf> {
    send: H3SendStream<B>,
    recv: H3RecvStream<B>,
}

impl<B: Buf> H3Stream<B> {
    pub(crate) fn from_handoff(h: BidiHandoff<B>) -> Self {
        H3Stream {
            send: H3SendStream::from_handoff(h.send),
            recv: H3RecvStream::from_handoff(h.recv),
        }
    }
}

impl<B: Buf> quic::SendStream<B> for H3Stream<B> {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_ready(cx)
    }
    fn send_data<T: Into<WriteBuf<B>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming> {
        self.send.send_data(data)
    }
    fn poll_finish(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StreamErrorIncoming>> {
        self.send.poll_finish(cx)
    }
    fn reset(&mut self, reset_code: u64) {
        self.send.reset(reset_code)
    }
    fn poll_stopped(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<u64>, StreamErrorIncoming>> {
        self.send.poll_stopped(cx)
    }
    fn send_id(&self) -> StreamId {
        self.send.send_id()
    }
}

impl<B: Buf> quic::RecvStream for H3Stream<B> {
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

impl<B: Buf> quic::BidiStream<B> for H3Stream<B> {
    type SendStream = H3SendStream<B>;
    type RecvStream = H3RecvStream<B>;
    fn split(self) -> (Self::SendStream, Self::RecvStream) {
        (self.send, self.recv)
    }
}

// ===================================================================
// Stream opener
// ===================================================================

/// The `h3::quic::OpenStreams` front-end (§6.1). Stream-ID allocation is
/// worker-owned; `poll_open_*` only submit an `OpenBidi`/`OpenUni` request
/// through the close-admission submit helper and await the worker's handoff.
/// A single-slot `pending_*` receiver makes repeated polls idempotent.
pub struct StreamOpener<B: Buf> {
    cmd_tx: mpsc::UnboundedSender<DriverCommand<B>>,
    shared: Arc<ConnShared>,
    pending_bidi: Option<oneshot::Receiver<Result<BidiHandoff<B>, Arc<ConnTerminal>>>>,
    pending_uni: Option<oneshot::Receiver<Result<SendHandoff<B>, Arc<ConnTerminal>>>>,
}

impl<B: Buf> StreamOpener<B> {
    pub(crate) fn from_parts(
        cmd_tx: mpsc::UnboundedSender<DriverCommand<B>>,
        shared: Arc<ConnShared>,
    ) -> Self {
        StreamOpener {
            cmd_tx,
            shared,
            pending_bidi: None,
            pending_uni: None,
        }
    }

    /// The terminal handed to a submitter the worker declined: the published
    /// connection terminal if present, else an adapter-bug `InternalError`
    /// (never a bare cancel, §5.2 M3).
    fn submit_terminal(&self) -> StreamErrorIncoming {
        match self.shared.conn_terminal.get() {
            Some(term) => conn_terminal_stream_err(&term),
            None => internal_stream_error("open declined without a published terminal"),
        }
    }
}

impl<B: Buf> Clone for StreamOpener<B> {
    fn clone(&self) -> Self {
        // Fresh empty pending slots: an in-flight open belongs to the original
        // clone (§6.1). This is the exact late-open race the M3 gate closes.
        StreamOpener {
            cmd_tx: self.cmd_tx.clone(),
            shared: Arc::clone(&self.shared),
            pending_bidi: None,
            pending_uni: None,
        }
    }
}

impl<B: Buf> quic::OpenStreams<B> for StreamOpener<B> {
    type BidiStream = H3Stream<B>;
    type SendStream = H3SendStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        if self.pending_bidi.is_none() {
            // Close-admission submit helper (§5.2 M3): a preset terminal or a
            // failed send resolves *this* poll locally, never stores a doomed
            // receiver.
            if let Some(term) = self.shared.conn_terminal.get() {
                return Poll::Ready(Err(conn_terminal_stream_err(&term)));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            if self
                .cmd_tx
                .send(DriverCommand::OpenBidi { reply: reply_tx })
                .is_err()
            {
                return Poll::Ready(Err(self.submit_terminal()));
            }
            self.pending_bidi = Some(reply_rx);
        }
        match Pin::new(self.pending_bidi.as_mut().unwrap()).poll(cx) {
            Poll::Ready(Ok(Ok(handoff))) => {
                self.pending_bidi = None;
                Poll::Ready(Ok(H3Stream::from_handoff(handoff)))
            }
            Poll::Ready(Ok(Err(term))) => {
                self.pending_bidi = None;
                Poll::Ready(Err(conn_terminal_stream_err(&term)))
            }
            Poll::Ready(Err(_)) => {
                // The worker dropped the reply without answering: fall back to
                // the published terminal (else InternalError), never a cancel.
                self.pending_bidi = None;
                Poll::Ready(Err(self.submit_terminal()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        if self.pending_uni.is_none() {
            if let Some(term) = self.shared.conn_terminal.get() {
                return Poll::Ready(Err(conn_terminal_stream_err(&term)));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            if self
                .cmd_tx
                .send(DriverCommand::OpenUni { reply: reply_tx })
                .is_err()
            {
                return Poll::Ready(Err(self.submit_terminal()));
            }
            self.pending_uni = Some(reply_rx);
        }
        match Pin::new(self.pending_uni.as_mut().unwrap()).poll(cx) {
            Poll::Ready(Ok(Ok(handoff))) => {
                self.pending_uni = None;
                Poll::Ready(Ok(H3SendStream::from_handoff(handoff)))
            }
            Poll::Ready(Ok(Err(term))) => {
                self.pending_uni = None;
                Poll::Ready(Err(conn_terminal_stream_err(&term)))
            }
            Poll::Ready(Err(_)) => {
                self.pending_uni = None;
                Poll::Ready(Err(self.submit_terminal()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        let _ = self.cmd_tx.send(DriverCommand::Close {
            code: code.value(),
            reason: Bytes::copy_from_slice(reason),
        });
    }
}

// ===================================================================
// Connection
// ===================================================================

/// The `h3::quic::Connection` front-end (§6): the two bounded accept receivers,
/// their per-direction accept-terminal cells and resume bits, and an embedded
/// `StreamOpener` it delegates `OpenStreams` to.
pub struct Connection<B: Buf> {
    accept_bidi_rx: mpsc::Receiver<BidiHandoff<B>>,
    accept_uni_rx: mpsc::Receiver<RecvHandoff<B>>,
    accept_terminal_bidi: TerminalCell<Arc<ConnTerminal>>,
    accept_terminal_uni: TerminalCell<Arc<ConnTerminal>>,
    accept_bidi_resume: Arc<AtomicBool>,
    accept_uni_resume: Arc<AtomicBool>,
    opener: StreamOpener<B>,
}

impl<B: Buf> Connection<B> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_parts(
        accept_bidi_rx: mpsc::Receiver<BidiHandoff<B>>,
        accept_uni_rx: mpsc::Receiver<RecvHandoff<B>>,
        accept_terminal_bidi: TerminalCell<Arc<ConnTerminal>>,
        accept_terminal_uni: TerminalCell<Arc<ConnTerminal>>,
        accept_bidi_resume: Arc<AtomicBool>,
        accept_uni_resume: Arc<AtomicBool>,
        opener: StreamOpener<B>,
    ) -> Self {
        Connection {
            accept_bidi_rx,
            accept_uni_rx,
            accept_terminal_bidi,
            accept_terminal_uni,
            accept_bidi_resume,
            accept_uni_resume,
            opener,
        }
    }

    /// Freed one bidi accept-queue slot: flip the bidi accept-resume bit and
    /// nudge the worker only on the false→true edge (§5.1 coalescing).
    fn signal_accept_bidi_resume(&self) {
        if !self.accept_bidi_resume.swap(true, Ordering::Relaxed) {
            let _ = self.opener.cmd_tx.send(DriverCommand::AcceptBidiResume);
        }
    }

    /// Freed one uni accept-queue slot: flip the uni accept-resume bit.
    fn signal_accept_uni_resume(&self) {
        if !self.accept_uni_resume.swap(true, Ordering::Relaxed) {
            let _ = self.opener.cmd_tx.send(DriverCommand::AcceptUniResume);
        }
    }
}

impl<B: Buf> quic::OpenStreams<B> for Connection<B> {
    type BidiStream = H3Stream<B>;
    type SendStream = H3SendStream<B>;

    fn poll_open_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>> {
        self.opener.poll_open_bidi(cx)
    }

    fn poll_open_send(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>> {
        self.opener.poll_open_send(cx)
    }

    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        self.opener.close(code, reason)
    }
}

impl<B: Buf> quic::Connection<B> for Connection<B> {
    type RecvStream = H3RecvStream<B>;
    type OpenStreams = StreamOpener<B>;

    fn poll_accept_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>> {
        match self.accept_uni_rx.poll_recv(cx) {
            Poll::Ready(Some(handoff)) => {
                self.signal_accept_uni_resume();
                Poll::Ready(Ok(H3RecvStream::from_handoff(handoff)))
            }
            Poll::Ready(None) => match self.accept_terminal_uni.poll(cx) {
                Poll::Ready(term) => Poll::Ready(Err(term.to_h3())),
                Poll::Pending => Poll::Ready(Err(ConnectionErrorIncoming::InternalError(
                    "uni accept channel closed without a published terminal".to_string(),
                ))),
            },
            Poll::Pending => match self.accept_terminal_uni.poll(cx) {
                Poll::Ready(term) => {
                    // Sealing-edge single recheck (M1): an accepted stream may
                    // have raced in just before the accept terminal.
                    if let Poll::Ready(Some(handoff)) = self.accept_uni_rx.poll_recv(cx) {
                        self.signal_accept_uni_resume();
                        return Poll::Ready(Ok(H3RecvStream::from_handoff(handoff)));
                    }
                    Poll::Ready(Err(term.to_h3()))
                }
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn poll_accept_bidi(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>> {
        match self.accept_bidi_rx.poll_recv(cx) {
            Poll::Ready(Some(handoff)) => {
                self.signal_accept_bidi_resume();
                Poll::Ready(Ok(H3Stream::from_handoff(handoff)))
            }
            Poll::Ready(None) => match self.accept_terminal_bidi.poll(cx) {
                Poll::Ready(term) => Poll::Ready(Err(term.to_h3())),
                Poll::Pending => Poll::Ready(Err(ConnectionErrorIncoming::InternalError(
                    "bidi accept channel closed without a published terminal".to_string(),
                ))),
            },
            Poll::Pending => match self.accept_terminal_bidi.poll(cx) {
                Poll::Ready(term) => {
                    if let Poll::Ready(Some(handoff)) = self.accept_bidi_rx.poll_recv(cx) {
                        self.signal_accept_bidi_resume();
                        return Poll::Ready(Ok(H3Stream::from_handoff(handoff)));
                    }
                    Poll::Ready(Err(term.to_h3()))
                }
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn opener(&self) -> Self::OpenStreams {
        // Clone → fresh pending slots (§6.1).
        self.opener.clone()
    }
}

impl<B: Buf> Drop for Connection<B> {
    fn drop(&mut self) {
        // Enqueue before the accept receivers close, so the worker cleans up
        // parked peer streams promptly (§6.2, iter9 finding 4).
        let _ = self.opener.cmd_tx.send(DriverCommand::ConnectionDropped);
    }
}

// ===================================================================
// §11 compile-time trait gate
// ===================================================================

/// Static assertion that every `h3::quic` trait the bridge must provide is
/// implemented by the front-end types (design §11). Never called; it fails to
/// compile if any signature drifts from h3 0.0.8.
fn _assert_h3_traits<B: Buf>() {
    fn is_connection<B: Buf, T: quic::Connection<B>>() {}
    fn is_open_streams<B: Buf, T: quic::OpenStreams<B>>() {}
    fn is_bidi_stream<B: Buf, T: quic::BidiStream<B>>() {}
    fn is_send_stream<B: Buf, T: quic::SendStream<B>>() {}
    fn is_recv_stream<T: quic::RecvStream>() {}

    is_connection::<B, Connection<B>>();
    is_open_streams::<B, StreamOpener<B>>();
    is_bidi_stream::<B, H3Stream<B>>();
    is_send_stream::<B, H3SendStream<B>>();
    is_recv_stream::<H3RecvStream<B>>();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CloseOrigin;
    use h3::quic::{Connection as _, OpenStreams as _, RecvStream as _, SendStream as _};
    use std::task::{RawWaker, RawWakerVTable, Waker};

    // ---- test plumbing ----

    fn noop_cx() -> Context<'static> {
        Context::from_waker(noop_waker_ref())
    }

    fn noop_waker_ref() -> &'static Waker {
        static VTABLE: RawWakerVTable = RawWakerVTable::new(
            |_| RawWaker::new(std::ptr::null(), &VTABLE),
            |_| {},
            |_| {},
            |_| {},
        );
        static WAKER: std::sync::OnceLock<Waker> = std::sync::OnceLock::new();
        WAKER.get_or_init(|| unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) })
    }

    /// A waker that sets a shared flag when woken, so a test can assert the
    /// SF-6 cap release actually re-scheduled a parked `poll_ready`.
    fn flag_waker(flag: Arc<AtomicBool>) -> Waker {
        let ptr = Arc::into_raw(flag) as *const ();
        unsafe { Waker::from_raw(RawWaker::new(ptr, &FLAG_VTABLE)) }
    }

    static FLAG_VTABLE: RawWakerVTable = RawWakerVTable::new(
        |p| unsafe {
            let arc = Arc::from_raw(p as *const AtomicBool);
            let cloned = arc.clone();
            std::mem::forget(arc);
            RawWaker::new(Arc::into_raw(cloned) as *const (), &FLAG_VTABLE)
        },
        |p| unsafe {
            let arc = Arc::from_raw(p as *const AtomicBool);
            arc.store(true, std::sync::atomic::Ordering::SeqCst);
        },
        |p| unsafe {
            let arc = Arc::from_raw(p as *const AtomicBool);
            arc.store(true, std::sync::atomic::Ordering::SeqCst);
            std::mem::forget(arc);
        },
        |p| unsafe {
            drop(Arc::from_raw(p as *const AtomicBool));
        },
    );

    #[allow(clippy::type_complexity)]
    fn recv_channel() -> (
        mpsc::Sender<Bytes>,
        TerminalCell<RecvEnd>,
        Arc<AtomicBool>,
        Arc<AtomicBool>,
        H3RecvStream<Bytes>,
        mpsc::UnboundedReceiver<DriverCommand<Bytes>>,
    ) {
        let (btx, brx) = mpsc::channel(4);
        let (ctx, crx) = mpsc::unbounded_channel();
        let terminal = TerminalCell::new();
        let resume = Arc::new(AtomicBool::new(false));
        let blocked = Arc::new(AtomicBool::new(false));
        let recv = H3RecvStream::from_handoff(RecvHandoff {
            id: 0,
            bytes: brx,
            terminal: terminal.clone(),
            resume: Arc::clone(&resume),
            blocked: Arc::clone(&blocked),
            cmd_tx: ctx.clone(),
            cleanup: crate::driver::HandoffCleanup::new(0, true, ctx),
        });
        (btx, terminal, resume, blocked, recv, crx)
    }

    fn send_half(
        id: u64,
    ) -> (
        TerminalCell<SendEnd>,
        H3SendStream<Bytes>,
        mpsc::UnboundedReceiver<DriverCommand<Bytes>>,
    ) {
        send_half_with(id, SendAccounting::new(None))
    }

    /// Like [`send_half`] but with caller-supplied [`SendAccounting`] so a test
    /// can drive the SF-6 cap-admission path and inspect residency.
    fn send_half_with(
        id: u64,
        accounting: Arc<SendAccounting>,
    ) -> (
        TerminalCell<SendEnd>,
        H3SendStream<Bytes>,
        mpsc::UnboundedReceiver<DriverCommand<Bytes>>,
    ) {
        let (ctx, crx) = mpsc::unbounded_channel();
        let status = TerminalCell::new();
        let send = H3SendStream::from_handoff(SendHandoff {
            id,
            status: status.clone(),
            cmd_tx: ctx.clone(),
            send_accounting: accounting,
            cleanup: crate::driver::HandoffCleanup::new(id, false, ctx),
        });
        (status, send, crx)
    }

    fn wbuf(payload: &'static [u8]) -> WriteBuf<Bytes> {
        WriteBuf::from(h3::proto::frame::Frame::Data(Bytes::from_static(payload)))
    }

    /// The full wire size (DATA frame header + payload) a `wbuf(payload)` buffers,
    /// which is what SF-6 accounting reserves.
    fn wire_len(payload: &'static [u8]) -> usize {
        wbuf(payload).remaining()
    }

    /// SF-6 (f): if the worker command channel is already closed when a reserved
    /// write is flushed, the dropped `Send` command carries the byte permit, so
    /// residency rolls back to its pre-attempt value. A failed enqueue must never
    /// leak reserved capacity against the aggregate cap (which would otherwise
    /// permanently shrink the usable send budget).
    #[test]
    fn sf6_enqueue_failure_rolls_back_reserved_bytes() {
        let acct = SendAccounting::new(Some(1024));
        let (status, mut send, crx) = send_half_with(0, Arc::clone(&acct));
        // Close the worker command channel so the next enqueue fails.
        drop(crx);
        // A terminal must be published for the front end to resolve the failure.
        status.set(SendEnd::Reset { error_code: 9 });

        let mut cx = noop_cx();
        send.send_data(wbuf(b"hello")).unwrap();
        assert_eq!(acct.resident(), 0, "nothing reserved until the flush");
        match send.poll_ready(&mut cx) {
            Poll::Ready(Err(_)) => {}
            other => panic!("expected terminal error on closed channel, got {other:?}"),
        }
        assert_eq!(
            acct.resident(),
            0,
            "a failed enqueue must not leak the reserved bytes"
        );
    }

    // ---- H3RecvStream ----

    #[test]
    fn poll_data_delivers_buffered_bytes_before_terminal() {
        let (btx, terminal, _resume, _blocked, mut recv, _crx) = recv_channel();
        // A byte is buffered AND the terminal is set: bytes win (§5.1 sealing).
        btx.try_send(Bytes::from_static(b"hi")).unwrap();
        terminal.set(RecvEnd::Fin);
        let mut cx = noop_cx();
        match recv.poll_data(&mut cx) {
            Poll::Ready(Ok(Some(b))) => assert_eq!(&b[..], b"hi"),
            other => panic!("expected buffered bytes first, got {other:?}"),
        }
        // Now the queue is drained: the sticky terminal maps to clean EOF.
        assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(None))));
    }

    #[test]
    fn poll_data_maps_fin_reset_conn() {
        let mut cx = noop_cx();
        // Fin → Ok(None)
        {
            let (_btx, terminal, _r, _blocked, mut recv, _c) = recv_channel();
            terminal.set(RecvEnd::Fin);
            assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(None))));
        }
        // Reset → StreamTerminated
        {
            let (_btx, terminal, _r, _blocked, mut recv, _c) = recv_channel();
            terminal.set(RecvEnd::Reset { error_code: 42 });
            match recv.poll_data(&mut cx) {
                Poll::Ready(Err(StreamErrorIncoming::StreamTerminated { error_code })) => {
                    assert_eq!(error_code, 42)
                }
                other => panic!("expected StreamTerminated, got {other:?}"),
            }
        }
        // Conn → ConnectionErrorIncoming
        {
            let (_btx, terminal, _r, _blocked, mut recv, _c) = recv_channel();
            terminal.set(RecvEnd::Conn(Arc::new(ConnTerminal::Timeout)));
            match recv.poll_data(&mut cx) {
                Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                    connection_error: ConnectionErrorIncoming::Timeout,
                })) => {}
                other => panic!("expected ConnectionErrorIncoming::Timeout, got {other:?}"),
            }
        }
    }

    #[test]
    fn poll_data_closed_channel_without_terminal_is_internal_error() {
        let (btx, _terminal, _r, _blocked, mut recv, _c) = recv_channel();
        drop(btx); // channel closed, no terminal published: adapter bug.
        let mut cx = noop_cx();
        match recv.poll_data(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(_),
            })) => {}
            other => panic!("expected InternalError, got {other:?}"),
        }
    }

    #[test]
    fn recv_resume_gated_when_worker_never_blocked() {
        // SF-2: consuming chunks while the worker was NOT parked must emit no
        // RecvResume — the wake is pure overhead if nobody is waiting.
        let (btx, _terminal, resume, blocked, mut recv, mut crx) = recv_channel();
        assert!(!blocked.load(Ordering::Relaxed));
        btx.try_send(Bytes::from_static(b"a")).unwrap();
        btx.try_send(Bytes::from_static(b"b")).unwrap();
        let mut cx = noop_cx();
        assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(Some(_)))));
        assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(Some(_)))));
        // Never blocked → resume bit untouched and no command emitted.
        assert!(!resume.load(Ordering::Relaxed));
        assert!(
            crx.try_recv().is_err(),
            "must not emit RecvResume when worker never blocked"
        );
    }

    #[test]
    fn recv_resume_sent_once_when_worker_blocked() {
        // SF-2: when the worker had parked (blocked=true), the first freed slot
        // emits exactly one RecvResume and clears the park flag; further frees in
        // the same park cycle do not resend.
        let (btx, _terminal, resume, blocked, mut recv, mut crx) = recv_channel();
        blocked.store(true, Ordering::Release);
        btx.try_send(Bytes::from_static(b"a")).unwrap();
        btx.try_send(Bytes::from_static(b"b")).unwrap();
        let mut cx = noop_cx();
        // First drain observes blocked → one RecvResume, blocked cleared.
        assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(Some(_)))));
        assert!(resume.load(Ordering::Relaxed));
        assert!(
            !blocked.load(Ordering::Relaxed),
            "park flag must be cleared"
        );
        match crx.try_recv() {
            Ok(DriverCommand::RecvResume { id: 0 }) => {}
            other => panic!("expected one RecvResume, got {other:?}"),
        }
        // Second drain: still in the same (now-cleared) cycle → no duplicate.
        assert!(matches!(recv.poll_data(&mut cx), Poll::Ready(Ok(Some(_)))));
        assert!(crx.try_recv().is_err(), "must not resend RecvResume");
    }

    #[test]
    fn recv_drop_enqueues_stop_sending_zero() {
        let (_btx, _terminal, _r, _blocked, recv, mut crx) = recv_channel();
        drop(recv);
        match crx.try_recv() {
            Ok(DriverCommand::StopSending { id: 0, code: 0 }) => {}
            other => panic!("expected StopSending(0), got {other:?}"),
        }
    }

    #[test]
    fn recv_drop_after_terminal_does_not_stop_send() {
        let (_btx, terminal, _r, _blocked, recv, mut crx) = recv_channel();
        terminal.set(RecvEnd::Fin);
        drop(recv);
        assert!(
            crx.try_recv().is_err(),
            "terminal recv must not stop-send on drop"
        );
    }

    // ---- H3SendStream ----

    #[test]
    fn send_data_single_slot_errors_on_double_stash() {
        let (_status, mut send, _crx) = send_half(0);
        assert!(send.send_data(wbuf(b"one")).is_ok());
        match send.send_data(wbuf(b"two")) {
            Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(_),
            }) => {}
            other => panic!("expected InternalError on double stash, got {other:?}"),
        }
    }

    #[test]
    fn poll_ready_returns_recorded_completion_once_then_sticky() {
        let (status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        // Idle readiness with no stash.
        assert!(matches!(send.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        // Stash + poll_ready enqueues a Send and awaits its completion.
        send.send_data(wbuf(b"body")).unwrap();
        assert!(matches!(send.poll_ready(&mut cx), Poll::Pending));
        let done = match crx.try_recv() {
            Ok(DriverCommand::Send { id: 0, done, .. }) => done,
            other => panic!("expected Send, got {other:?}"),
        };
        // Worker records success; even if a terminal arrives afterward, the
        // recorded result is reported once.
        done.complete(Ok(()));
        status.set(SendEnd::Stopped { error_code: 7 });
        assert!(matches!(send.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        // Subsequent idle poll now sees the sticky terminal.
        match send.poll_ready(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::StreamTerminated { error_code: 7 })) => {}
            other => panic!("expected sticky StreamTerminated, got {other:?}"),
        }
    }

    #[test]
    fn poll_stopped_pending_while_idle_then_reports_stop() {
        let (status, mut send, _crx) = send_half(0);
        let woken = Arc::new(AtomicBool::new(false));
        let waker = flag_waker(woken.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(send.poll_stopped(&mut cx).is_pending());
        assert!(!woken.load(Ordering::SeqCst));

        status.set(SendEnd::Stopped { error_code: 7 });
        assert!(
            woken.load(Ordering::SeqCst),
            "STOP_SENDING wakes poll_stopped"
        );
        assert!(matches!(
            send.poll_stopped(&mut cx),
            Poll::Ready(Ok(Some(7)))
        ));
        // Sticky.
        assert!(matches!(
            send.poll_stopped(&mut cx),
            Poll::Ready(Ok(Some(7)))
        ));
    }

    #[test]
    fn poll_stopped_reports_none_after_local_reset() {
        let mut cx = noop_cx();

        // A local reset outranks a STOP_SENDING the worker publishes later.
        let (status, mut send, _crx) = send_half(0);
        send.reset(9);
        assert!(matches!(send.poll_stopped(&mut cx), Poll::Ready(Ok(None))));
        status.set(SendEnd::Stopped { error_code: 7 });
        assert!(matches!(send.poll_stopped(&mut cx), Poll::Ready(Ok(None))));

        // The reset as published by the worker.
        let (status, mut send, _crx) = send_half(4);
        status.set(SendEnd::Reset { error_code: 3 });
        assert!(matches!(send.poll_stopped(&mut cx), Poll::Ready(Ok(None))));
    }

    #[test]
    fn poll_stopped_errors_on_connection_terminal() {
        let mut cx = noop_cx();

        // The connection ended underneath the stream.
        let (status, mut send, _crx) = send_half(8);
        status.set(SendEnd::Conn(Arc::new(ConnTerminal::Timeout)));
        match send.poll_stopped(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::Timeout,
            })) => {}
            other => panic!("expected connection error, got {other:?}"),
        }
    }

    #[test]
    fn poll_stopped_reports_none_once_finish_completes() {
        let (status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        assert!(send.poll_finish(&mut cx).is_pending());
        let done = match crx.try_recv() {
            Ok(DriverCommand::Finish { id: 0, done }) => done,
            other => panic!("expected Finish, got {other:?}"),
        };

        let woken = Arc::new(AtomicBool::new(false));
        let waker = flag_waker(woken.clone());
        let mut watch_cx = Context::from_waker(&waker);
        assert!(send.poll_stopped(&mut watch_cx).is_pending());

        // What the worker does once quiche accepts the FIN.
        done.send(Ok(())).unwrap();
        status.wake_watcher();
        assert!(woken.load(Ordering::SeqCst), "finish wakes poll_stopped");
        assert!(matches!(
            send.poll_stopped(&mut watch_cx),
            Poll::Ready(Ok(None))
        ));
        // The finish result stays available to `poll_finish`, and a terminal
        // published afterward does not change either result.
        status.set(SendEnd::Stopped { error_code: 7 });
        assert!(matches!(send.poll_finish(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(
            send.poll_stopped(&mut watch_cx),
            Poll::Ready(Ok(None))
        ));
    }

    #[test]
    fn poll_stopped_reports_stop_that_failed_the_finish() {
        let (status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        assert!(send.poll_finish(&mut cx).is_pending());
        let done = match crx.try_recv() {
            Ok(DriverCommand::Finish { id: 0, done }) => done,
            other => panic!("expected Finish, got {other:?}"),
        };
        status.set(SendEnd::Stopped { error_code: 5 });
        done.send(Err(SendEnd::Stopped { error_code: 5 })).unwrap();
        assert!(matches!(
            send.poll_stopped(&mut cx),
            Poll::Ready(Ok(Some(5)))
        ));
        match send.poll_finish(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::StreamTerminated { error_code: 5 })) => {}
            other => panic!("expected StreamTerminated, got {other:?}"),
        }
    }

    #[test]
    fn poll_stopped_and_poll_ready_wakers_do_not_replace_each_other() {
        let (status, mut send, _crx) = send_half(0);
        let stopped_woken = Arc::new(AtomicBool::new(false));
        let ready_woken = Arc::new(AtomicBool::new(false));
        let stopped_waker = flag_waker(stopped_woken.clone());
        let ready_waker = flag_waker(ready_woken.clone());

        assert!(send
            .poll_stopped(&mut Context::from_waker(&stopped_waker))
            .is_pending());
        // An idle `poll_ready` registers on the status cell's poller slot.
        assert!(matches!(
            send.poll_ready(&mut Context::from_waker(&ready_waker)),
            Poll::Ready(Ok(()))
        ));

        status.set(SendEnd::Stopped { error_code: 7 });
        assert!(stopped_woken.load(Ordering::SeqCst), "poll_stopped woken");
        assert!(ready_woken.load(Ordering::SeqCst), "poll_ready woken");
    }

    /// SF-3 / SC-004: K sequential `send_data`→`poll_ready` cycles reuse a single
    /// per-stream completion cell (no per-chunk `oneshot` allocation). Each flush
    /// advances the cell one generation and completes exactly once, in order.
    #[test]
    fn poll_ready_reuses_one_completion_cell_across_writes() {
        let (_status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        const K: u64 = 6;
        for expected_gen in 1..=K {
            send.send_data(wbuf(b"chunk")).unwrap();
            // Flush enqueues a Send and awaits its completion (worker not yet run).
            assert!(matches!(send.poll_ready(&mut cx), Poll::Pending));
            assert_eq!(
                send.write_generation(),
                expected_gen,
                "one generation bump per write — the cell is reused, not reallocated"
            );
            let done = match crx.try_recv() {
                Ok(DriverCommand::Send { id: 0, done, .. }) => done,
                other => panic!("expected Send, got {other:?}"),
            };
            // Worker completes this generation; the front end reports it once.
            done.complete(Ok(()));
            assert!(matches!(send.poll_ready(&mut cx), Poll::Ready(Ok(()))));
            // Idle readiness afterward — completion consumed exactly once.
            assert!(matches!(send.poll_ready(&mut cx), Poll::Ready(Ok(()))));
        }
        assert_eq!(
            send.write_generation(),
            K,
            "one cell reused for all K writes"
        );
    }

    /// SF-6: with the default (unlimited) accounting a `poll_ready` flush always
    /// admits immediately, reserving the write's bytes and releasing them when
    /// the worker completes it — residency is tracked but never bounds admission.
    #[test]
    fn sf6_unlimited_accounting_tracks_and_releases_bytes() {
        let acct = SendAccounting::new(None);
        let (_status, mut send, mut crx) = send_half_with(0, Arc::clone(&acct));
        let mut cx = noop_cx();
        assert_eq!(acct.resident(), 0);
        send.send_data(wbuf(b"hello")).unwrap();
        // Admits immediately (unlimited) and awaits completion; the buffer's wire
        // size (frame header + payload) is resident.
        assert!(matches!(send.poll_ready(&mut cx), Poll::Pending));
        let hello = wire_len(b"hello");
        assert_eq!(acct.resident(), hello, "reserved on admission");
        let (done, permit) = match crx.try_recv() {
            Ok(DriverCommand::Send { done, permit, .. }) => (done, permit),
            other => panic!("expected Send, got {other:?}"),
        };
        assert!(permit.is_some(), "front end carries a byte permit (SF-6)");
        assert_eq!(permit.as_ref().unwrap().bytes(), hello);
        // Residency persists while the command is in flight (permit held here).
        assert_eq!(acct.resident(), hello);
        done.complete(Ok(()));
        // Dropping the permit at the completion chokepoint releases the bytes.
        drop(permit);
        assert_eq!(acct.resident(), 0, "released once the permit dropped");
        assert!(matches!(send.poll_ready(&mut cx), Poll::Ready(Ok(()))));
    }

    /// SF-6: a finite aggregate cap parks a write that would exceed it (async
    /// backpressure — never dropped or reordered) and re-admits it, waking the
    /// parked task, once an outstanding permit releases. Two streams share one
    /// accounting to exercise the *aggregate* bound.
    #[test]
    fn sf6_capped_accounting_parks_then_admits_on_release() {
        let hello = wire_len(b"hello");
        let x = wire_len(b"x");
        // Cap sized so one "hello" exactly fills it; a second write must park.
        let acct = SendAccounting::new(Some(hello));
        let (_sa, mut send_a, mut crx_a) = send_half_with(0, Arc::clone(&acct));
        let (_sb, mut send_b, mut crx_b) = send_half_with(4, Arc::clone(&acct));

        // Stream A fills the cap and awaits completion.
        let mut cx_a = noop_cx();
        send_a.send_data(wbuf(b"hello")).unwrap();
        assert!(matches!(send_a.poll_ready(&mut cx_a), Poll::Pending));
        assert_eq!(acct.resident(), hello);
        let cmd_a = crx_a.try_recv().expect("A admitted");

        // Stream B's write would exceed the cap → parks (Pending) and emits NO
        // command. Its waker is registered for the release.
        let woken = Arc::new(AtomicBool::new(false));
        let waker = flag_waker(woken.clone());
        let mut cx_b = Context::from_waker(&waker);
        send_b.send_data(wbuf(b"x")).unwrap();
        assert!(matches!(send_b.poll_ready(&mut cx_b), Poll::Pending));
        assert!(crx_b.try_recv().is_err(), "B must not enqueue over the cap");
        assert_eq!(
            acct.resident(),
            hello,
            "B's bytes not reserved while parked"
        );

        // A's write completes; dropping its command releases the permit and wakes
        // B's parked task.
        drop(cmd_a);
        assert_eq!(acct.resident(), 0, "A released");
        assert!(
            woken.load(std::sync::atomic::Ordering::SeqCst),
            "release woke B"
        );

        // B retries (as the runtime would after the wake) and now admits in order.
        assert!(matches!(send_b.poll_ready(&mut cx_b), Poll::Pending));
        assert_eq!(acct.resident(), x, "B admitted after A freed capacity");
        match crx_b.try_recv() {
            Ok(DriverCommand::Send { id: 4, permit, .. }) => {
                assert_eq!(permit.as_ref().unwrap().bytes(), x);
            }
            other => panic!("expected B's Send after release, got {other:?}"),
        }
    }

    /// SF-3: a `Send` still queued (unapplied) when the connection closes resolves
    /// its generation exactly once through the reusable completer — never a bare
    /// cancel, never a hang (gpt#7 lifecycle). Here the completer is dropped
    /// without completing (mirroring an unapplied command dropped at close), so
    /// `poll_ready` resolves through the sticky terminal.
    #[test]
    fn poll_ready_unapplied_send_resolves_via_sticky_terminal() {
        let (status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        send.send_data(wbuf(b"body")).unwrap();
        assert!(matches!(send.poll_ready(&mut cx), Poll::Pending));
        // Intercept and DROP the Send's completer without completing it, as the
        // driver would when a command is dropped unapplied at connection close.
        let done = match crx.try_recv() {
            Ok(DriverCommand::Send { id: 0, done, .. }) => done,
            other => panic!("expected Send, got {other:?}"),
        };
        drop(done); // fires Cancelled into the reusable cell
                    // A terminal is published (as on_conn_close would). poll_ready resolves
                    // the cancelled completion through the sticky terminal exactly once.
        status.set(SendEnd::Stopped { error_code: 9 });
        match send.poll_ready(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::StreamTerminated { error_code: 9 })) => {}
            other => panic!("expected sticky StreamTerminated, got {other:?}"),
        }
    }

    #[test]
    fn poll_finish_idempotent_one_finish() {
        let (_status, mut send, mut crx) = send_half(0);
        let mut cx = noop_cx();
        assert!(matches!(send.poll_finish(&mut cx), Poll::Pending));
        let done = match crx.try_recv() {
            Ok(DriverCommand::Finish { id: 0, done }) => done,
            other => panic!("expected Finish, got {other:?}"),
        };
        // No second Finish is enqueued while the first is in flight.
        assert!(matches!(send.poll_finish(&mut cx), Poll::Pending));
        assert!(crx.try_recv().is_err(), "must not enqueue a second Finish");
        done.send(Ok(())).unwrap();
        assert!(matches!(send.poll_finish(&mut cx), Poll::Ready(Ok(()))));
        // Retained result on every later poll.
        assert!(matches!(send.poll_finish(&mut cx), Poll::Ready(Ok(()))));
        assert!(crx.try_recv().is_err());
    }

    // Regression (review finding): a failed poll_finish (command channel closed
    // with no sticky terminal) must RETAIN its error; a later poll must not
    // default to Ok via the `finalized` branch.
    #[test]
    fn poll_finish_failure_is_retained_not_success() {
        let (_status, mut send, crx) = send_half(0);
        drop(crx); // close the control channel → the Finish send fails
        let mut cx = noop_cx();
        match send.poll_finish(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(_),
            })) => {}
            other => panic!("expected InternalError on first poll, got {other:?}"),
        }
        // The next poll must return the SAME error, never Ok.
        match send.poll_finish(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::InternalError(_),
            })) => {}
            other => panic!("finalized failure must not become Ok, got {other:?}"),
        }
    }

    #[test]
    fn reset_enqueues_once_and_finalizes() {
        let (_status, mut send, mut crx) = send_half(4);
        send.reset(7);
        match crx.try_recv() {
            Ok(DriverCommand::Reset { id: 4, code: 7 }) => {}
            other => panic!("expected Reset(7), got {other:?}"),
        }
        // Idempotent: a second reset enqueues nothing.
        send.reset(9);
        assert!(crx.try_recv().is_err(), "must not enqueue a second Reset");
        // poll_finish after reset returns the sticky local terminal.
        let mut cx = noop_cx();
        match send.poll_finish(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::StreamTerminated { error_code: 7 })) => {}
            other => panic!("expected sticky reset terminal, got {other:?}"),
        }
    }

    #[test]
    fn send_drop_enqueues_graceful_finish() {
        let (_status, send, mut crx) = send_half(0);
        drop(send);
        match crx.try_recv() {
            Ok(DriverCommand::Finish { id: 0, .. }) => {}
            other => panic!("expected graceful Finish on drop, got {other:?}"),
        }
    }

    #[test]
    fn send_drop_after_finalize_does_not_finish() {
        let (_status, mut send, mut crx) = send_half(0);
        send.reset(3);
        let _ = crx.try_recv(); // the Reset
        drop(send);
        assert!(
            crx.try_recv().is_err(),
            "finalized send must not finish on drop"
        );
    }

    // Regression (final review, GPT): a materialized handoff dropped BEFORE the
    // front end converts it (open cancelled after the worker's reply.send(Ok)
    // succeeded, or a queued accepted handoff dropped when Connection drops)
    // must enqueue direction-aware cleanup so the stream is not leaked (§6.2).
    #[test]
    fn dropped_recv_handoff_enqueues_stop_sending() {
        let (_btx, brx) = mpsc::channel(1);
        let (ctx, mut crx) = mpsc::unbounded_channel::<DriverCommand<Bytes>>();
        let handoff = RecvHandoff {
            id: 8,
            bytes: brx,
            terminal: TerminalCell::new(),
            resume: Arc::new(AtomicBool::new(false)),
            blocked: Arc::new(AtomicBool::new(false)),
            cmd_tx: ctx.clone(),
            cleanup: crate::driver::HandoffCleanup::new(8, true, ctx),
        };
        drop(handoff); // unconsumed → the guard fires
        match crx.try_recv() {
            Ok(DriverCommand::StopSending { id: 8, code: 0 }) => {}
            other => panic!("expected StopSending on dropped handoff, got {other:?}"),
        }
    }

    #[test]
    fn dropped_send_handoff_enqueues_finish() {
        let (ctx, mut crx) = mpsc::unbounded_channel::<DriverCommand<Bytes>>();
        let handoff = SendHandoff {
            id: 8,
            status: TerminalCell::new(),
            cmd_tx: ctx.clone(),
            send_accounting: SendAccounting::new(None),
            cleanup: crate::driver::HandoffCleanup::new(8, false, ctx),
        };
        drop(handoff);
        match crx.try_recv() {
            Ok(DriverCommand::Finish { id: 8, .. }) => {}
            other => panic!("expected graceful Finish on dropped handoff, got {other:?}"),
        }
    }

    #[test]
    fn converted_handoff_disarms_guard() {
        // recv_channel()/send_half() convert via from_handoff → the guard is
        // disarmed, so conversion enqueues nothing; only the STREAM object's own
        // Drop later enqueues cleanup.
        let (_btx, _terminal, _resume, _blocked, recv, mut crx) = recv_channel();
        assert!(
            crx.try_recv().is_err(),
            "conversion must not fire the guard"
        );
        drop(recv);
        assert!(
            matches!(crx.try_recv(), Ok(DriverCommand::StopSending { .. })),
            "stream Drop (not the disarmed guard) enqueues cleanup"
        );
    }

    // ---- StreamOpener ----

    fn opener() -> (
        StreamOpener<Bytes>,
        mpsc::UnboundedReceiver<DriverCommand<Bytes>>,
        Arc<ConnShared>,
    ) {
        let (ctx, crx) = mpsc::unbounded_channel();
        let shared = ConnShared::new(None);
        (
            StreamOpener::from_parts(ctx, Arc::clone(&shared)),
            crx,
            shared,
        )
    }

    #[test]
    fn stream_opener_submit_helper_resolves_terminal_when_conn_terminal_preset() {
        let (mut op, mut crx, shared) = opener();
        shared.conn_terminal.set(Arc::new(ConnTerminal::AppClose {
            origin: CloseOrigin::Peer,
            error_code: 0x101,
            reason: Bytes::new(),
        }));
        let mut cx = noop_cx();
        match op.poll_open_bidi(&mut cx) {
            Poll::Ready(Err(StreamErrorIncoming::ConnectionErrorIncoming {
                connection_error: ConnectionErrorIncoming::ApplicationClose { error_code: 0x101 },
            })) => {}
            _ => panic!("expected preset terminal resolution"),
        }
        // No doomed OpenBidi was enqueued.
        assert!(
            crx.try_recv().is_err(),
            "must not submit under a preset terminal"
        );
    }

    #[test]
    fn cloned_opener_has_fresh_pending_slots() {
        let (mut op, mut crx, _shared) = opener();
        let mut cx = noop_cx();
        // Submit stores a pending receiver in the original.
        assert!(matches!(op.poll_open_bidi(&mut cx), Poll::Pending));
        assert!(op.pending_bidi.is_some());
        assert!(matches!(crx.try_recv(), Ok(DriverCommand::OpenBidi { .. })));
        // The clone starts empty (§6.1).
        let clone = op.clone();
        assert!(clone.pending_bidi.is_none());
        assert!(clone.pending_uni.is_none());
    }

    #[test]
    fn opener_open_bidi_resolves_handoff_into_stream() {
        let (mut op, mut crx, _shared) = opener();
        let mut cx = noop_cx();
        assert!(matches!(op.poll_open_bidi(&mut cx), Poll::Pending));
        let reply = match crx.try_recv() {
            Ok(DriverCommand::OpenBidi { reply }) => reply,
            other => panic!("expected OpenBidi, got {other:?}"),
        };
        // Fabricate a worker handoff.
        let (_btx, brx) = mpsc::channel(1);
        let (ictx, _icrx) = mpsc::unbounded_channel();
        let handoff = BidiHandoff {
            send: SendHandoff {
                id: 0,
                status: TerminalCell::new(),
                cmd_tx: ictx.clone(),
                send_accounting: SendAccounting::new(None),
                cleanup: crate::driver::HandoffCleanup::new(0, false, ictx.clone()),
            },
            recv: RecvHandoff {
                id: 0,
                bytes: brx,
                terminal: TerminalCell::new(),
                resume: Arc::new(AtomicBool::new(false)),
                blocked: Arc::new(AtomicBool::new(false)),
                cmd_tx: ictx.clone(),
                cleanup: crate::driver::HandoffCleanup::new(0, true, ictx),
            },
        };
        reply.send(Ok(handoff)).ok().expect("deliver handoff");
        match op.poll_open_bidi(&mut cx) {
            Poll::Ready(Ok(_stream)) => {}
            _ => panic!("expected resolved H3Stream"),
        }
        assert!(op.pending_bidi.is_none(), "slot cleared after resolution");
    }

    // ---- Connection ----

    #[allow(clippy::type_complexity)]
    fn connection() -> (
        Connection<Bytes>,
        mpsc::Sender<BidiHandoff<Bytes>>,
        TerminalCell<Arc<ConnTerminal>>,
        Arc<AtomicBool>,
        mpsc::UnboundedReceiver<DriverCommand<Bytes>>,
    ) {
        let (btx, brx) = mpsc::channel(4);
        let (_utx, urx) = mpsc::channel(4);
        let (ctx, crx) = mpsc::unbounded_channel();
        let at_bidi = TerminalCell::new();
        let at_uni = TerminalCell::new();
        let rb = Arc::new(AtomicBool::new(false));
        let ru = Arc::new(AtomicBool::new(false));
        let shared = ConnShared::new(None);
        let opener = StreamOpener::from_parts(ctx, shared);
        let conn = Connection::from_parts(
            brx,
            urx,
            at_bidi.clone(),
            at_uni,
            Arc::clone(&rb),
            ru,
            opener,
        );
        (conn, btx, at_bidi, rb, crx)
    }

    fn make_bidi_handoff() -> BidiHandoff<Bytes> {
        let (_btx, brx) = mpsc::channel(1);
        let (ictx, _icrx) = mpsc::unbounded_channel();
        BidiHandoff {
            send: SendHandoff {
                id: 0,
                status: TerminalCell::new(),
                cmd_tx: ictx.clone(),
                send_accounting: SendAccounting::new(None),
                cleanup: crate::driver::HandoffCleanup::new(0, false, ictx.clone()),
            },
            recv: RecvHandoff {
                id: 0,
                bytes: brx,
                terminal: TerminalCell::new(),
                resume: Arc::new(AtomicBool::new(false)),
                blocked: Arc::new(AtomicBool::new(false)),
                cmd_tx: ictx.clone(),
                cleanup: crate::driver::HandoffCleanup::new(0, true, ictx),
            },
        }
    }

    #[test]
    fn poll_accept_bidi_delivers_then_maps_terminal() {
        let (mut conn, btx, at_bidi, rb, mut crx) = connection();
        let mut cx = noop_cx();
        // A queued accepted stream is delivered, flipping the accept-resume bit.
        btx.try_send(make_bidi_handoff()).unwrap();
        match conn.poll_accept_bidi(&mut cx) {
            Poll::Ready(Ok(_stream)) => {}
            _ => panic!("expected accepted stream"),
        }
        assert!(rb.load(Ordering::Relaxed));
        match crx.try_recv() {
            Ok(DriverCommand::AcceptBidiResume) => {}
            other => panic!("expected AcceptBidiResume, got {other:?}"),
        }
        // Empty queue + accept terminal → mapped connection error.
        at_bidi.set(Arc::new(ConnTerminal::Timeout));
        match conn.poll_accept_bidi(&mut cx) {
            Poll::Ready(Err(ConnectionErrorIncoming::Timeout)) => {}
            _ => panic!("expected Timeout"),
        }
    }

    #[test]
    fn poll_accept_bidi_sealing_recheck_yields_queued_stream_before_terminal() {
        let (mut conn, btx, at_bidi, _rb, _crx) = connection();
        let mut cx = noop_cx();
        // Both a queued stream AND the accept terminal are present: the stream
        // must win (M1 sealing-edge recheck).
        btx.try_send(make_bidi_handoff()).unwrap();
        at_bidi.set(Arc::new(ConnTerminal::Timeout));
        match conn.poll_accept_bidi(&mut cx) {
            Poll::Ready(Ok(_stream)) => {}
            _ => panic!("expected queued stream ahead of terminal"),
        }
    }

    #[test]
    fn connection_drop_enqueues_connection_dropped() {
        let (conn, _btx, _at, _rb, mut crx) = connection();
        drop(conn);
        match crx.try_recv() {
            Ok(DriverCommand::ConnectionDropped) => {}
            other => panic!("expected ConnectionDropped, got {other:?}"),
        }
    }
}
