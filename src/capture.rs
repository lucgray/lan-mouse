use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::StreamExt;
use input_capture::{
    CaptureError, CaptureEvent, CaptureHandle, InputCapture, InputCaptureError, Position,
    WindowIdentifier,
};
use input_event::{
    Event, KeyboardEvent,
    diagnostics::{self, Control, Stage},
    scancode,
};
use lan_mouse_proto::ProtoEvent;
use local_channel::mpsc::{Receiver, Sender, channel};
use tokio::task::{JoinHandle, spawn_local};
use tokio_util::sync::CancellationToken;

use crate::connect::{CleanupTarget, IncomingEvent, LanMouseConnection};
use crate::remap::KeyRemap;
use crate::scroll::ScrollInvert;

pub(crate) struct Capture {
    cancellation_token: CancellationToken,
    request_tx: Sender<CaptureRequest>,
    task: JoinHandle<()>,
    reenable_pending: RefCell<std::rc::Weak<CaptureRetryLease>>,
    release_pending: RefCell<std::rc::Weak<CaptureReleaseLease>>,
    settings_pending: RefCell<std::rc::Weak<RefCell<Option<CaptureSettings>>>>,
    event_rx: Receiver<ICaptureEvent>,
}

/// Shared lifetime of one explicit retry, including its status feedback.
/// The source stores only a Weak reference so consumption can reopen admission.
#[derive(Debug)]
pub(crate) struct CaptureRetryLease;

#[derive(Debug)]
struct CaptureReleaseLease;

pub(crate) enum ICaptureEvent {
    FileOffer(crate::file_transfer::Offer, std::net::SocketAddr),
    /// First Ack for this crossing; only now request the file selection.
    ClientReady(u64),
    ClipboardProgress {
        received: u64,
        total: u64,
    },
    ConnectFailed {
        handle: u64,
        error: crate::connect::LanMouseConnectionError,
    },
    Connected {
        handle: u64,
    },
    Disconnected {
        handle: u64,
    },
    /// a client was entered, at the given normalized cross-axis
    /// position along the edge it was entered at
    CaptureBegin(CaptureHandle, f64),
    /// capture disabled
    CaptureDisabled(Option<Rc<CaptureRetryLease>>),
    /// A backend failed and capture was disabled until explicitly re-enabled.
    CaptureFailed(String, Option<Rc<CaptureRetryLease>>),
    /// Cleanup is still owned by this attempt; capture cannot resume yet.
    CaptureCleanupPending(String, Option<Rc<CaptureRetryLease>>),
    /// capture enabled
    CaptureEnabled(Option<Rc<CaptureRetryLease>>, bool),
    /// A (new) client was entered.
    /// In contrast to [`ICaptureEvent::CaptureBegin`] this
    /// event is only triggered when the capture was
    /// explicitly released in the meantime by
    /// either the remote client leaving its device region,
    /// a new device entering the screen or the release bind.
    ClientEntered(u64),
    /// The previously active client was left, i.e. capture
    /// was released for the given handle. Mirrors
    /// [`ICaptureEvent::ClientEntered`] for the leave side
    /// and fires on every release path (release-bind chord,
    /// remote `Leave`, explicit `Release` request, send
    /// failure, or destroy of the active capture).
    ClientLeft(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CaptureType {
    /// a normal input capture
    Default,
    /// A capture interested only in begin/return events.
    /// The capture is released immediately, if there is no
    /// Default capture at the same position.
    EnterOnly,
}

#[derive(Clone, Debug)]
enum CaptureRequest {
    /// capture must release the mouse
    Release(Rc<CaptureReleaseLease>),
    /// add a capture client
    Create(CaptureHandle, Position, CaptureType),
    /// destroy a capture client
    Destroy(CaptureHandle),
    /// reenable input capture
    Reenable(Rc<CaptureRetryLease>),
    /// Latest settings in a continuous group; None means already consumed.
    Settings(Rc<RefCell<Option<CaptureSettings>>>),
}

#[derive(Debug, Default)]
struct CaptureSettings {
    release_bind: Option<Vec<scancode::Linux>>,
    jail_bind: Option<Vec<scancode::Linux>>,
    enter_binds: Option<HashMap<lan_mouse_ipc::Position, Vec<scancode::Linux>>>,
    remap: Option<Box<KeyRemap>>,
    scroll_invert: Option<ScrollInvert>,
}

impl Capture {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        backend: Option<input_capture::Backend>,
        conn: LanMouseConnection,
        release_bind: Vec<scancode::Linux>,
        jail_bind: Vec<scancode::Linux>,
        enter_binds: HashMap<lan_mouse_ipc::Position, Vec<scancode::Linux>>,
        window_identifier: Arc<Mutex<Option<WindowIdentifier>>>,
        remap: KeyRemap,
        scroll_invert: ScrollInvert,
    ) -> Self {
        let (request_tx, request_rx) = channel();
        let (event_tx, event_rx) = channel();
        let cancellation_token = CancellationToken::new();
        let capture_task = CaptureTask {
            retry: None,
            active_client: None,
            backend,
            cancellation_token: cancellation_token.clone(),
            captures: Default::default(),
            conn,
            event_tx,
            request_rx,
            release_bind: Rc::new(RefCell::new(release_bind)),
            enter_binds,
            remap,
            scroll_invert,
            state: Default::default(),
            jail: Cell::new(false),
            jail_bind: RefCell::new(jail_bind),
            jail_bind_prev_engaged: Cell::new(false),
            window_identifier,
            enter_t: 0.5,
            pending_modifiers: None,
        };
        let task = spawn_local(capture_task.run());
        Self {
            reenable_pending: Default::default(),
            release_pending: Default::default(),
            settings_pending: Default::default(),
            cancellation_token,
            request_tx,
            task,
            event_rx,
        }
    }

    fn request(&self, request: CaptureRequest) {
        if self.request_tx.send(request).is_err() {
            log::error!("capture task gone, dropping request");
        }
    }

    pub(crate) fn reenable(&self) {
        if self.reenable_pending.borrow().strong_count() != 0 {
            return;
        }
        self.separate_release_requests();
        self.separate_settings_updates();
        let retry = Rc::new(CaptureRetryLease);
        *self.reenable_pending.borrow_mut() = Rc::downgrade(&retry);
        self.request(CaptureRequest::Reenable(retry));
    }

    pub(crate) async fn terminate(&mut self) {
        self.cancellation_token.cancel();
        log::debug!("terminating capture");
        if let Err(e) = (&mut self.task).await {
            log::warn!("{e}");
        }
    }

    pub(crate) fn create(
        &self,
        handle: CaptureHandle,
        pos: lan_mouse_ipc::Position,
        capture_type: CaptureType,
    ) {
        self.separate_release_requests();
        self.separate_settings_updates();
        let pos = to_capture_pos(pos);
        self.request(CaptureRequest::Create(handle, pos, capture_type));
    }

    pub(crate) fn destroy(&self, handle: CaptureHandle) {
        self.separate_release_requests();
        self.separate_settings_updates();
        self.request(CaptureRequest::Destroy(handle));
    }

    // A configuration/lifecycle command separates release groups. Retain its
    // FIFO boundary rather than swallowing a release submitted after it.
    fn separate_release_requests(&self) {
        *self.release_pending.borrow_mut() = std::rc::Weak::new();
    }

    pub(crate) fn release(&self) {
        if self.release_pending.borrow().strong_count() != 0 {
            return;
        }
        self.separate_settings_updates();
        let release = Rc::new(CaptureReleaseLease);
        *self.release_pending.borrow_mut() = Rc::downgrade(&release);
        self.request(CaptureRequest::Release(release));
    }

    pub(crate) async fn event(&mut self) -> Option<ICaptureEvent> {
        self.event_rx.recv().await
    }

    pub(crate) fn is_alive(&self) -> bool {
        !self.task.is_finished()
    }

    fn separate_settings_updates(&self) {
        *self.settings_pending.borrow_mut() = std::rc::Weak::new();
    }

    fn update_settings(&self, edit: impl FnOnce(&mut CaptureSettings)) {
        self.separate_release_requests();
        if let Some(marker) = self.settings_pending.borrow().upgrade() {
            if let Some(settings) = marker.borrow_mut().as_mut() {
                edit(settings);
                return;
            }
        }
        let mut settings = CaptureSettings::default();
        edit(&mut settings);
        let marker = Rc::new(RefCell::new(Some(settings)));
        *self.settings_pending.borrow_mut() = Rc::downgrade(&marker);
        self.request(CaptureRequest::Settings(marker));
    }

    pub(crate) fn set_release_bind(&mut self, bind: Vec<scancode::Linux>) {
        self.update_settings(|settings| settings.release_bind = Some(bind));
    }

    pub(crate) fn set_jail_bind(&mut self, bind: Vec<scancode::Linux>) {
        self.update_settings(|settings| settings.jail_bind = Some(bind));
    }

    pub(crate) fn set_enter_binds(
        &mut self,
        binds: HashMap<lan_mouse_ipc::Position, Vec<scancode::Linux>>,
    ) {
        self.update_settings(|settings| settings.enter_binds = Some(binds));
    }

    pub(crate) fn set_remap(&mut self, remap: KeyRemap) {
        self.update_settings(|settings| settings.remap = Some(Box::new(remap)));
    }

    pub(crate) fn set_scroll_invert(&mut self, scroll_invert: ScrollInvert) {
        self.update_settings(|settings| settings.scroll_invert = Some(scroll_invert));
    }
}

/// debounce a statement `$st`, i.e. the statement is executed only if the
/// time since the previous execution is at least `$dur`.
/// `$prev` is used to keep track of this timestamp
macro_rules! debounce {
    ($prev:ident, $dur:expr, $st:stmt) => {
        let exec = match $prev.get() {
            None => true,
            Some(instant) if instant.elapsed() > $dur => true,
            _ => false,
        };
        if exec {
            $prev.replace(Some(Instant::now()));
            $st
        }
    };
}

struct CaptureTask {
    retry: Option<Rc<CaptureRetryLease>>,
    active_client: Option<CaptureHandle>,
    backend: Option<input_capture::Backend>,
    cancellation_token: CancellationToken,
    captures: Vec<(CaptureHandle, Position, CaptureType)>,
    conn: LanMouseConnection,
    event_tx: Sender<ICaptureEvent>,
    release_bind: Rc<RefCell<Vec<scancode::Linux>>>,
    enter_binds: HashMap<lan_mouse_ipc::Position, Vec<scancode::Linux>>,
    remap: KeyRemap,
    scroll_invert: ScrollInvert,
    request_rx: Receiver<CaptureRequest>,
    state: State,
    /// jail the mouse cursor to the local machine
    jail: Cell<bool>,
    jail_bind: RefCell<Vec<scancode::Linux>>,
    /// last observed "jail bind engaged" state, for edge detection
    jail_bind_prev_engaged: Cell<bool>,
    window_identifier: Arc<Mutex<Option<WindowIdentifier>>>,
    /// normalized cross-axis position from the most recent
    /// [`CaptureEvent::Begin`], reused when [`State::WaitingForAck`]
    /// re-sends `Enter` — it's the same logical crossing, just retried.
    enter_t: f64,
    /// last `Modifiers` update observed while still waiting for the
    /// enter ack. The lock-state sync emitted right after
    /// [`CaptureEvent::Begin`] must not be replaced by the `Enter`
    /// retry like a regular input event, so it is queued here and
    /// flushed once the ack arrives.
    pending_modifiers: Option<KeyboardEvent>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReleaseMode {
    NotifyPeer,
    Silent,
    AbortPeer,
}

impl CaptureTask {
    fn add_capture(&mut self, handle: CaptureHandle, pos: Position, capture_type: CaptureType) {
        // Reconnect and config reload can both re-arm the same logical handle.
        if self.captures.contains(&(handle, pos, capture_type)) {
            return;
        }
        self.remove_capture(handle);
        self.captures.push((handle, pos, capture_type));
    }

    fn remove_capture(&mut self, handle: CaptureHandle) {
        self.captures.retain(|&(h, ..)| handle != h);
    }

    fn is_default_capture_at(&self, pos: Position) -> bool {
        self.captures
            .iter()
            .any(|&(_, p, t)| p == pos && t == CaptureType::Default)
    }

    fn capture_enter_binds(&self) -> HashMap<Position, Vec<scancode::Linux>> {
        self.enter_binds
            .iter()
            .map(|(&pos, bind)| (to_capture_pos(pos), bind.clone()))
            .collect()
    }

    async fn create_backend_capture(
        capture: &mut InputCapture,
        handle: CaptureHandle,
        pos: Position,
        capture_type: CaptureType,
    ) -> Result<(), CaptureError> {
        match capture_type {
            CaptureType::Default => capture.create(handle, pos).await,
            CaptureType::EnterOnly => capture.create_enter_only(handle, pos).await,
        }
    }

    async fn run(mut self) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        loop {
            let result = self.do_capture().await;
            report_capture_exit(&self.event_tx, &result, self.retry.take());
            loop {
                tokio::select! {
                    r = self.request_rx.recv() => match r {
                        None => return,
                        Some(CaptureRequest::Reenable(retry)) => { self.retry = Some(retry); break; },
                        Some(CaptureRequest::Create(h, p, t)) => self.add_capture(h, p, t),
                        Some(CaptureRequest::Destroy(h)) => self.remove_capture(h),
                        Some(CaptureRequest::Release(_release)) => { /* nothing to do */ }
                        Some(CaptureRequest::Settings(marker)) => {
                            let settings = marker.borrow_mut().take();
                            if let Some(settings) = settings { self.install_settings(settings); }
                        }
                    },
                    _ = self.cancellation_token.cancelled() => return,
                }
            }
        }
    }

    async fn do_capture(&mut self) -> Result<(), InputCaptureError> {
        /* allow cancelling capture request */
        let mut capture = tokio::select! {
            r = InputCapture::new(self.backend, self.window_identifier.clone()) => r?,
            _ = self.cancellation_token.cancelled() => return Ok(()),
        };

        // the backend is recreated whenever a capture session
        // restarts, so the binds have to be re-applied here rather
        // than only when they change
        capture.set_enter_binds(self.capture_enter_binds());

        let _capture_guard = DropGuard::new(
            self.event_tx.clone(),
            ICaptureEvent::CaptureEnabled(self.retry.clone(), capture.shortcut_inhibit_missing()),
            ICaptureEvent::CaptureDisabled(self.retry.clone()),
        );

        /* create barriers for active clients */
        let r = self.create_captures(&mut capture).await;
        if let Err(e) = r {
            return await_capture_termination(
                &self.event_tx,
                self.retry.clone(),
                Err(e.into()),
                capture.terminate(),
            )
            .await;
        }

        let result = self.do_capture_session(&mut capture).await;
        self.finish_capture_session(&mut capture, result).await
    }

    async fn finish_capture_session(
        &mut self,
        capture: &mut InputCapture,
        r: Result<(), InputCaptureError>,
    ) -> Result<(), InputCaptureError> {
        let event_tx = self.event_tx.clone();
        let reason = r
            .as_ref()
            .err()
            .map(ToString::to_string)
            .unwrap_or_else(|| "backend termination has not completed".into());
        await_capture_cleanup(&event_tx, self.retry.clone(), &reason, async {
            let mut result = r;
            if result.is_err() {
                // AbortPeer cancels the saved transport before native release.
                let release = self
                    .release_capture_with(capture, ReleaseMode::AbortPeer, None)
                    .await;
                if let Err(error) = &release {
                    log::warn!("failed to release capture after backend error: {error}");
                }
                result = capture_result_after_cleanup(result, release, "native release");
                self.remap.reset_session();
            }
            // Retain one owner/progress timer across release and termination.
            capture_result_after_termination(result, capture.terminate().await)
        })
        .await
    }

    async fn create_captures(&mut self, capture: &mut InputCapture) -> Result<(), CaptureError> {
        let captures = self.captures.clone();
        for (handle, pos, capture_type) in captures {
            tokio::select! {
                r = Self::create_backend_capture(capture, handle, pos, capture_type) => r?,
                _ = self.cancellation_token.cancelled() => return Ok(()),
            }
        }
        Ok(())
    }

    async fn do_capture_session(
        &mut self,
        capture: &mut InputCapture,
    ) -> Result<(), InputCaptureError> {
        let disconnected = self.conn.disconnect_signal();
        loop {
            // Drain closure notices before another input can reconnect this target.
            let mut release = Ok(());
            for handle in self.conn.take_disconnected() {
                if self.active_client == Some(handle) {
                    release = self.handle_disconnected(capture, handle).await;
                }
                notify(&self.event_tx, ICaptureEvent::Disconnected { handle });
            }
            // A native release failure must not swallow the remaining notices.
            release?;
            tokio::select! {
                _ = disconnected.notified() => {},
                event = capture.next() => match event {
                    Some(event) => self.handle_capture_event(capture, event?).await?,
                    None => return self.capture_stream_ended(),
                },
                (handle, incoming) = self.conn.recv_incoming() => {
                    // File offers, progress and link status are independent of
                    // the active edge. Clipboard payloads use the service watch.
                    let event = match incoming {
                        IncomingEvent::Event(event) => event,
                        IncomingEvent::FileOffer(offer, addr) => {
                            notify(&self.event_tx, ICaptureEvent::FileOffer(offer, addr));
                            continue;
                        }
                        IncomingEvent::ClipboardProgress { received, total } => {
                            notify(&self.event_tx, ICaptureEvent::ClipboardProgress { received, total });
                            continue;
                        }
                        IncomingEvent::ConnectFailed(error) => {
                            notify(&self.event_tx, ICaptureEvent::ConnectFailed { handle, error });
                            continue;
                        }
                        IncomingEvent::Connected => {
                            notify(&self.event_tx, ICaptureEvent::Connected { handle });
                            continue;
                        }
                    };
                    if self.active_client != Some(handle) {
                        // Late Ack/Leave cannot change an idle or different capture.
                        continue;
                    }

                    match event {
                        ProtoEvent::Ack(_) if self.state == State::WaitingForAck => {
                            log::info!("client {handle} acknowledged the connection!");
                            self.state = State::Sending;
                            notify(&self.event_tx, ICaptureEvent::ClientReady(handle));
                            let inputs = entry_modifiers(self.pending_modifiers.take(), &mut self.remap, |key| capture.keys_pressed(&[key]));
                            for input in inputs {
                                if !self.forward_input(capture, ProtoEvent::Input(input), handle).await? {
                                    break;
                                }
                            }
                        }
                        // client disconnected
                        ProtoEvent::Leave(_, t) => {
                            diagnostics::control(Stage::Capture, handle, Control::RemoteReturn, t);
                            log::info!("releasing capture: left remote client device region");
                            self.release_capture(capture, Some(t)).await?;
                        },
                        _ => {}
                    }
                },
                e = self.request_rx.recv() => match e {
                    None => return Ok(()),
                    Some(CaptureRequest::Reenable(_retry)) => { /* already active */ },
                    Some(CaptureRequest::Release(release)) => self.release_requested(capture, release).await?,
                    Some(CaptureRequest::Create(h, p, t)) => {
                        self.add_capture(h, p, t);
                        Self::create_backend_capture(capture, h, p, t).await?;
                    }
                    Some(CaptureRequest::Destroy(h)) => {
                        // A failed native release must not re-create this edge on retry.
                        self.remove_capture(h);
                        // If the capture we're tearing down is the
                        // currently-active one, treat this as a
                        // release for hook purposes. The release_capture
                        // path also clears active_client and flushes
                        // pressed-key state to the peer; without this,
                        // `cli deactivate` (or a hostname change
                        // re-creating the client) would skip leave_hook.
                        if self.active_client == Some(h) {
                            self.release_capture(capture, None).await?;
                        }
                        capture.destroy(h).await?;
                    }
                    Some(CaptureRequest::Settings(marker)) => {
                        // Detach a fixed snapshot before awaiting remap cleanup.
                        // Later edits must enqueue their own notification.
                        let settings = marker.borrow_mut().take();
                        if let Some(settings) = settings { self.apply_live_settings(capture, settings).await?; }
                    }
                },
                _ = self.cancellation_token.cancelled() => break,
            }
        }
        Ok(())
    }

    fn capture_stream_ended(&self) -> Result<(), InputCaptureError> {
        if self.cancellation_token.is_cancelled() {
            return Ok(());
        }
        Err(CaptureError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "input capture stream closed unexpectedly",
        ))
        .into())
    }

    /// Toggle the "mouse jail" whenever the jail bind is engaged, i.e. all
    /// its keys are currently pressed. This has the caveat of mod keys
    /// toggling to the programmatic state of the jail, not the
    /// physical state of the keys. For example, if ScrollLock is the jail
    /// bind, and it is engaged when the app starts, the jail's state
    /// will be inverted from the physical state of the key.
    /// This is a tradeoff to avoid significant overhead and platform-specific code.
    /// Remembers if the key(s) were already engaged on a previous call, so that
    /// auto-repeat does not toggle the jail repeatedly.
    ///
    /// Returns whether the key(s) of the bind /are currently engaged.
    fn update_jail_from_bind(&mut self, capture: &InputCapture) -> bool {
        let bind = self.jail_bind.borrow();
        if bind.is_empty() {
            return false;
        }
        let engaged = capture.keys_pressed(&bind);
        let jail = jail_bind_edge(engaged, self.jail_bind_prev_engaged.get(), self.jail.get());
        self.jail_bind_prev_engaged.replace(engaged);
        self.jail.replace(jail);
        engaged
    }

    async fn handle_capture_event(
        &mut self,
        capture: &mut InputCapture,
        event: (CaptureHandle, CaptureEvent),
    ) -> Result<(), CaptureError> {
        let (handle, event) = event;
        log::trace!("({handle}): {event:?}");
        // Destroy can retire an already-expanded event. Ignore it before
        // release/jail/peer state changes, and resolve both routing fields once.
        let Some(&(_, pos, capture_type)) = self.captures.iter().find(|(h, ..)| *h == handle)
        else {
            log::debug!("dropping stale capture event for handle {handle}");
            return Ok(());
        };

        match &event {
            CaptureEvent::Input(input) => diagnostics::event(Stage::Capture, handle, input),
            CaptureEvent::Begin(t) => {
                diagnostics::control(Stage::Capture, handle, Control::Edge, *t);
            }
            CaptureEvent::End => {
                if self.active_client == Some(handle) {
                    diagnostics::control(Stage::Capture, handle, Control::BackendStopped, 0.0);
                    log::warn!("input backend stopped forwarding to client {handle}");
                    return self.release_capture(capture, None).await;
                }
                return Ok(());
            }
        }

        let release_engaged = {
            let bind = self.release_bind.borrow();
            !bind.is_empty() && capture.keys_pressed(&bind)
        };
        if release_engaged {
            diagnostics::control(Stage::Capture, handle, Control::ReleaseBind, 0.0);
            log::info!("releasing capture: release-bind pressed");
            return self.release_capture(capture, None).await;
        }

        // arm/disarm the mouse jail whenever the jail bind is engaged (see
        // update_jail_from_bind).
        if matches!(event, CaptureEvent::Input(Event::Keyboard(_)))
            && self.update_jail_from_bind(capture)
        {
            // the jail trigger key(s) must not reach the peer
            return Ok(());
        }

        if capture_type == CaptureType::EnterOnly && !self.is_default_capture_at(pos) {
            // release() invalidates the rest of this crossing's cached fanout.
            // Notify all incoming peers sharing this edge before releasing it.
            if let CaptureEvent::Begin(t) = event {
                for &(peer, edge, _) in &self.captures {
                    if edge == pos {
                        notify(&self.event_tx, ICaptureEvent::CaptureBegin(peer, t));
                    }
                }
            }
            return capture.release().await;
        }
        if let CaptureEvent::Begin(t) = event {
            notify(&self.event_tx, ICaptureEvent::CaptureBegin(handle, t));
        }
        if capture_type == CaptureType::EnterOnly {
            return Ok(());
        }

        // Input buffered before release or routed for another handle must not
        // re-enter a peer without a fresh Begin for that target.
        if matches!(event, CaptureEvent::Input(_)) && self.active_client != Some(handle) {
            return Ok(());
        }

        // mouse jail active: confine this machine's input to the local screen,
        // do not transfer it across an edge to a peer
        if self.jail.get() {
            return Ok(());
        }

        // activated a new client
        if matches!(event, CaptureEvent::Begin(_)) && Some(handle) != self.active_client {
            self.state = State::WaitingForAck;
            self.active_client.replace(handle);
            notify(&self.event_tx, ICaptureEvent::ClientEntered(handle));
        }

        let opposite_pos = to_proto_pos(pos.opposite());

        let events: Vec<ProtoEvent> = match event {
            CaptureEvent::End => return Ok(()),
            CaptureEvent::Begin(t) => {
                self.enter_t = t;
                vec![ProtoEvent::Enter(opposite_pos, t)]
            }
            CaptureEvent::Input(e) => match self.state {
                // connection not acknowledged, repeat `Enter` event
                State::WaitingForAck => {
                    if matches!(e, Event::Keyboard(KeyboardEvent::Key { .. })) {
                        diagnostics::control(Stage::Capture, handle, Control::WaitingForAck, 0.0);
                    }
                    if let Event::Keyboard(mods @ KeyboardEvent::Modifiers { .. }) = e {
                        self.pending_modifiers = Some(mods);
                    }
                    vec![ProtoEvent::Enter(opposite_pos, self.enter_t)]
                }
                // a single physical event can resolve into 0-2 outgoing
                // events once chord remapping buffers/replays a
                // modifier (see `KeyRemap::apply`)
                State::Sending => self
                    .remap
                    .apply(e)
                    .into_iter()
                    .map(|e| ProtoEvent::Input(self.scroll_invert.apply(e)))
                    .collect(),
            },
        };

        for event in events {
            if !self.forward_input(capture, event, handle).await? {
                break;
            }
        }
        Ok(())
    }

    async fn forward_input(
        &mut self,
        capture: &mut InputCapture,
        event: ProtoEvent,
        handle: CaptureHandle,
    ) -> Result<bool, CaptureError> {
        let timing_event = match &event {
            ProtoEvent::Input(Event::Keyboard(key)) => Some(Event::Keyboard(*key)),
            ProtoEvent::Input(Event::Pointer(pointer)) => Some(Event::Pointer(*pointer)),
            _ => None,
        };
        if let Some(input) = &timing_event {
            diagnostics::event(Stage::Send, handle, input);
        }
        let started = diagnostics::enabled().then(Instant::now);
        let result = tokio::select! {
            _ = self.cancellation_token.cancelled() => Err(crate::connect::LanMouseConnectionError::NotConnected),
            result = self.conn.send(event, handle) => result,
        };
        if let Some(started) = started {
            diagnostics::duration(Stage::Sent, started.elapsed());
        }
        if let Err(error) = result {
            diagnostics::control(Stage::Capture, handle, Control::SendFailed, 0.0);
            const DUR: Duration = Duration::from_millis(500);
            debounce!(PREV_LOG, DUR, log::warn!("releasing capture: {error}"));
            self.release_capture_with(capture, ReleaseMode::Silent, None)
                .await?;
            return Ok(false);
        }
        if let Some(input) = &timing_event {
            diagnostics::event(Stage::Sent, handle, input);
        }
        Ok(true)
    }

    async fn handle_disconnected(
        &mut self,
        capture: &mut InputCapture,
        handle: CaptureHandle,
    ) -> Result<(), CaptureError> {
        log::info!("releasing capture: client {handle} transport disconnected");
        self.release_capture_with(capture, ReleaseMode::Silent, None)
            .await
    }

    fn install_settings(&mut self, settings: CaptureSettings) {
        if let Some(bind) = settings.release_bind {
            *self.release_bind.borrow_mut() = bind;
        }
        if let Some(bind) = settings.jail_bind {
            *self.jail_bind.borrow_mut() = bind;
        }
        if let Some(binds) = settings.enter_binds {
            self.enter_binds = binds;
        }
        if let Some(remap) = settings.remap {
            self.remap = *remap;
        }
        if let Some(invert) = settings.scroll_invert {
            self.scroll_invert = invert;
        }
    }

    async fn apply_live_settings(
        &mut self,
        capture: &mut InputCapture,
        mut settings: CaptureSettings,
    ) -> Result<(), CaptureError> {
        let result = if let Some(remap) = settings.remap.take() {
            self.update_remap(capture, *remap).await
        } else {
            Ok(())
        };
        let enter_binds_changed = settings.enter_binds.is_some();
        self.install_settings(settings);
        if enter_binds_changed {
            capture.set_enter_binds(self.capture_enter_binds());
        }
        result
    }

    async fn update_remap(
        &mut self,
        capture: &mut InputCapture,
        remap: KeyRemap,
    ) -> Result<(), CaptureError> {
        if self.remap.same_rules(&remap) {
            // A reload must not erase a held chord's resolved target.
            return Ok(());
        }
        let release = if self.active_client.is_some() {
            // Send releases with the rules that produced the original downs.
            self.release_capture(capture, None).await
        } else {
            Ok(())
        };
        // Retain the new desired rules even if native release fails. The caller
        // propagates that failure into the existing owned cleanup path.
        self.remap = remap;
        release
    }

    async fn release_requested(
        &mut self,
        capture: &mut InputCapture,
        _release: Rc<CaptureReleaseLease>,
    ) -> Result<(), CaptureError> {
        // Keep admission through native restoration and peer cleanup. The
        // session loop cannot start another capture while this await is active.
        self.release_capture(capture, None).await?;
        capture.remote_enter()
    }

    async fn release_capture(
        &mut self,
        capture: &mut InputCapture,
        warp_to: Option<f64>,
    ) -> Result<(), CaptureError> {
        self.release_capture_with(capture, ReleaseMode::NotifyPeer, warp_to)
            .await
    }

    /// releases the capture, optionally warping the cursor to a
    /// normalized cross-axis position `warp_to` along the edge it was
    /// captured at first — set when the peer told us to leave with a
    /// specific hand-back spot (see [`ProtoEvent::Leave`]), `None` for
    /// a plain release (release-bind, explicit release request, ...)
    async fn release_capture_with(
        &mut self,
        capture: &mut InputCapture,
        mode: ReleaseMode,
        warp_to: Option<f64>,
    ) -> Result<(), CaptureError> {
        self.pending_modifiers = None;
        self.state = State::WaitingForAck;
        let active = self.active_client.take();
        diagnostics::control(
            Stage::Capture,
            active,
            Control::Release,
            warp_to.unwrap_or(-1.0),
        );
        let abort = active.and_then(|handle| {
            self.conn
                .capture_revision(handle)
                .map(|revision| (handle, revision))
        });
        let cleanup = active.and_then(|handle| self.conn.prepare_cleanup(handle));
        let mut events = Vec::new();
        for key in capture.take_pressed_keys() {
            if let Some(target) = self.remap.release_key(key) {
                events.push(ProtoEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                    time: 0,
                    key: target as u32,
                    state: 0,
                })));
            }
        }
        self.remap.reset_session();
        if let Some(handle) = active {
            notify(&self.event_tx, ICaptureEvent::ClientLeft(handle));
        }
        // Normal release restores the pointer before peer cleanup. Fatal capture
        // errors cancel the original transport first; neither path reconnects it.
        let release = async {
            match warp_to {
                Some(t) => capture.release_to(t).await,
                None => capture.release().await,
            }
        };
        release_native_capture(
            &self.conn,
            abort,
            cleanup.as_ref(),
            mode == ReleaseMode::AbortPeer,
            release,
        )
        .await?;
        if let (Some(handle), Some(cleanup), ReleaseMode::NotifyPeer) = (active, cleanup, mode) {
            // Cleanup is one pinned batch. Only report key-ups as sent when
            // the transport confirms the entire batch, never on cancellation.
            let key_ups = diagnostics::enabled().then(|| events.clone());
            let trace_keys = |stage| {
                if let Some(keys) = &key_ups {
                    for event in keys {
                        if let ProtoEvent::Input(input) = event {
                            diagnostics::event(stage, handle, input);
                        }
                    }
                }
            };
            events.push(ProtoEvent::Input(Event::Keyboard(
                KeyboardEvent::Modifiers {
                    depressed: 0,
                    latched: 0,
                    locked: 0,
                    group: 0,
                },
            )));
            events.push(ProtoEvent::Leave(0, 0.5));
            trace_keys(Stage::Send);
            tokio::select! {
                _ = self.cancellation_token.cancelled() => {},
                result = self.conn.send_cleanup(cleanup, events) => match result {
                    Ok(()) => trace_keys(Stage::Sent),
                    Err(error) => log::warn!("capture release network cleanup failed: {error}"),
                },
            }
        }
        Ok(())
    }
}

async fn release_native_capture<F>(
    conn: &LanMouseConnection,
    active: Option<(CaptureHandle, u64)>,
    cleanup: Option<&CleanupTarget>,
    abort_before_release: bool,
    release: F,
) -> Result<(), CaptureError>
where
    F: std::future::Future<Output = Result<(), CaptureError>>,
{
    let abort = || {
        if let Some((handle, revision)) = active {
            conn.abort_capture(handle, revision, cleanup);
        } else if let Some(cleanup) = cleanup {
            conn.abort_cleanup(cleanup);
        }
    };
    if abort_before_release {
        abort();
    }
    let result = release.await;
    // The original generation was already canceled on the fatal path. A late
    // release error must not re-resolve the handle or close a replacement.
    if result.is_err() && !abort_before_release {
        abort();
    }
    result
}

async fn await_capture_cleanup<F>(
    event_tx: &Sender<ICaptureEvent>,
    retry: Option<Rc<CaptureRetryLease>>,
    reason: &str,
    cleanup: F,
) -> Result<(), InputCaptureError>
where
    F: std::future::Future<Output = Result<(), InputCaptureError>>,
{
    tokio::pin!(cleanup);
    tokio::select! {
        biased;
        result = &mut cleanup => result,
        _ = tokio::time::sleep(Duration::from_millis(250)) => {
            log::warn!("input capture cleanup is still pending: {reason}");
            notify(event_tx, ICaptureEvent::CaptureCleanupPending(reason.into(), retry));
            // Feedback does not cancel cleanup or allow a replacement owner.
            // Continue polling this same chain, with no second progress timer.
            cleanup.await
        }
    }
}

async fn await_capture_termination<F>(
    event_tx: &Sender<ICaptureEvent>,
    retry: Option<Rc<CaptureRetryLease>>,
    result: Result<(), InputCaptureError>,
    termination: F,
) -> Result<(), InputCaptureError>
where
    F: std::future::Future<Output = Result<(), CaptureError>>,
{
    let reason = result
        .as_ref()
        .err()
        .map(ToString::to_string)
        .unwrap_or_else(|| "backend termination has not completed".into());
    await_capture_cleanup(event_tx, retry, &reason, async {
        capture_result_after_termination(result, termination.await)
    })
    .await
}

fn capture_result_after_termination(
    result: Result<(), InputCaptureError>,
    termination: Result<(), CaptureError>,
) -> Result<(), InputCaptureError> {
    capture_result_after_cleanup(result, termination, "backend termination")
}

fn capture_result_after_cleanup(
    result: Result<(), InputCaptureError>,
    cleanup: Result<(), CaptureError>,
    stage: &str,
) -> Result<(), InputCaptureError> {
    match (result, cleanup) {
        (Err(error), Err(cleanup)) => Err(CaptureError::Io(std::io::Error::other(format!(
            "{error}; {stage} also failed: {cleanup}"
        )))
        .into()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(cleanup)) => Err(cleanup.into()),
        (Ok(()), Ok(())) => Ok(()),
    }
}

fn report_capture_exit(
    event_tx: &Sender<ICaptureEvent>,
    result: &Result<(), InputCaptureError>,
    retry: Option<Rc<CaptureRetryLease>>,
) {
    if let Err(error) = result {
        log::warn!("input capture exited: {error}");
        notify(
            event_tx,
            ICaptureEvent::CaptureFailed(error.to_string(), retry),
        );
    }
}

thread_local! {
    static PREV_LOG: Cell<Option<Instant>> = const { Cell::new(None) };
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    #[default]
    WaitingForAck,
    Sending,
}

/// Whether engaging `bind` (all keys currently pressed) is a *fresh* engagement
/// given the previous state, returning the resulting jail flag. Edge-triggered
/// on the false -> true transition, so auto-repeat does not toggle the jail
/// repeatedly.
fn jail_bind_edge(engaged: bool, prev_engaged: bool, current_jail: bool) -> bool {
    if engaged && !prev_engaged {
        !current_jail
    } else {
        current_jail
    }
}

fn to_capture_pos(pos: lan_mouse_ipc::Position) -> input_capture::Position {
    match pos {
        lan_mouse_ipc::Position::Left => input_capture::Position::Left,
        lan_mouse_ipc::Position::Right => input_capture::Position::Right,
        lan_mouse_ipc::Position::Top => input_capture::Position::Top,
        lan_mouse_ipc::Position::Bottom => input_capture::Position::Bottom,
    }
}

fn to_proto_pos(pos: input_capture::Position) -> lan_mouse_proto::Position {
    match pos {
        input_capture::Position::Left => lan_mouse_proto::Position::Left,
        input_capture::Position::Right => lan_mouse_proto::Position::Right,
        input_capture::Position::Top => lan_mouse_proto::Position::Top,
        input_capture::Position::Bottom => lan_mouse_proto::Position::Bottom,
    }
}

/// Apply the last mask first (Windows sends lock bits only), then restore
/// physical modifiers still held at Ack. Do not replay typing or taps.
fn entry_modifiers(
    snapshot: Option<KeyboardEvent>,
    remap: &mut KeyRemap,
    held: impl Fn(scancode::Linux) -> bool,
) -> Vec<Event> {
    let mut inputs = snapshot
        .map(|mods| remap.apply(Event::Keyboard(mods)))
        .unwrap_or_default();
    for &key in input_event::HELD_MODIFIERS {
        if held(key) {
            inputs.extend(remap.apply(Event::Keyboard(KeyboardEvent::Key {
                time: 0,
                key: key as u32,
                state: 1,
            })));
        }
    }
    inputs
}

fn notify<T>(tx: &Sender<T>, event: T) {
    if tx.send(event).is_err() {
        log::debug!("service channel closed, dropping capture notification");
    }
}

struct DropGuard<T> {
    tx: Sender<T>,
    on_drop: Option<T>,
}

impl<T> DropGuard<T> {
    fn new(tx: Sender<T>, on_new: T, on_drop: T) -> Self {
        notify(&tx, on_new);
        let on_drop = Some(on_drop);
        Self { tx, on_drop }
    }
}

impl<T> Drop for DropGuard<T> {
    fn drop(&mut self) {
        if let Some(item) = self.on_drop.take() {
            notify(&self.tx, item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_restores_only_held_modifiers_through_key_remapping() {
        use scancode::Linux::{KeyA, KeyLeftCtrl, KeyLeftMeta};
        let mut remap = KeyRemap::new(HashMap::from([(KeyLeftMeta, KeyLeftCtrl)]), vec![]);
        let snapshot = KeyboardEvent::Modifiers {
            depressed: 0,
            latched: 0,
            locked: 16,
            group: 0,
        };
        let events = entry_modifiers(Some(snapshot), &mut remap, |k| {
            k == KeyLeftMeta || k == KeyA
        });
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0],
            Event::Keyboard(KeyboardEvent::Modifiers { locked: 16, .. })
        ));
        assert!(
            matches!(events[1], Event::Keyboard(KeyboardEvent::Key { key, state: 1, .. }) if key == KeyLeftCtrl as u32)
        );
        assert!(entry_modifiers(None, &mut remap, |_| false).is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stale_handle_event_preserves_current_capture_without_panicking() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let conn = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients,
                );
                let sender = conn.sender();
                let transport = Arc::new(RefusedConnection {
                    succeed_send: true,
                    ..Default::default()
                });
                sender
                    .install_test_connection(
                        handle,
                        "127.0.0.1:2".parse().unwrap(),
                        transport.clone(),
                    )
                    .await;
                let (event_tx, mut events) = channel();
                let (_requests, request_rx) = channel();
                let mut task = CaptureTask {
                    retry: None,
                    active_client: Some(handle),
                    backend: Some(input_capture::Backend::Dummy),
                    cancellation_token: CancellationToken::new(),
                    captures: vec![(handle, Position::Left, CaptureType::Default)],
                    conn,
                    event_tx,
                    request_rx,
                    release_bind: Default::default(),
                    enter_binds: Default::default(),
                    remap: Default::default(),
                    scroll_invert: Default::default(),
                    state: State::Sending,
                    jail: Cell::new(false),
                    jail_bind: Default::default(),
                    jail_bind_prev_engaged: Cell::new(false),
                    window_identifier: Default::default(),
                    enter_t: 0.5,
                    pending_modifiers: None,
                };
                let mut capture =
                    InputCapture::new(Some(input_capture::Backend::Dummy), Default::default())
                        .await
                        .unwrap();
                for event in [
                    CaptureEvent::Begin(0.75),
                    CaptureEvent::End,
                    CaptureEvent::Input(Event::Pointer(input_event::PointerEvent::Motion {
                        time: 0,
                        dx: 1.0,
                        dy: 2.0,
                    })),
                ] {
                    task.handle_capture_event(&mut capture, (handle + 1, event))
                        .await
                        .unwrap();
                    assert_eq!(task.active_client, Some(handle));
                    assert!(matches!(task.state, State::Sending));
                    assert!(transport.sent.lock().unwrap().is_empty());
                    assert!(futures::FutureExt::now_or_never(events.recv()).is_none());
                }
                task.handle_capture_event(&mut capture, (handle, CaptureEvent::End))
                    .await
                    .unwrap();
                assert!(task.active_client.is_none());
                assert_eq!(task.state, State::WaitingForAck);
                assert!(matches!(
                    futures::FutureExt::now_or_never(events.recv()).flatten().unwrap(),
                    ICaptureEvent::ClientLeft(h) if h == handle
                ));
                task.add_capture(7, Position::Right, CaptureType::EnterOnly);
                task.add_capture(7, Position::Right, CaptureType::EnterOnly);
                task.add_capture(8, Position::Right, CaptureType::EnterOnly);
                task.handle_capture_event(&mut capture, (7, CaptureEvent::Begin(0.25)))
                    .await
                    .unwrap();
                for peer in [7, 8] {
                    assert!(matches!(
                        futures::FutureExt::now_or_never(events.recv()).flatten().unwrap(),
                        ICaptureEvent::CaptureBegin(h, 0.25) if h == peer
                    ));
                }
                assert!(futures::FutureExt::now_or_never(events.recv()).is_none());
                capture.terminate().await.unwrap();
                sender.terminate().await;
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn continuous_capture_settings_keep_one_latest_snapshot() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (request_tx, mut requests) = channel();
                let (_events, event_rx) = channel();
                let mut source = Capture {
                    cancellation_token: CancellationToken::new(),
                    reenable_pending: Default::default(),
                    release_pending: Default::default(),
                    settings_pending: Default::default(),
                    request_tx,
                    event_rx,
                    task: spawn_local(async {}),
                };
                for edit in 0..10_000 {
                    let latest = edit % 2 != 0;
                    source.set_release_bind(vec![if latest {
                        scancode::Linux::KeyB
                    } else {
                        scancode::Linux::KeyA
                    }]);
                    source.set_jail_bind(vec![if latest {
                        scancode::Linux::KeyD
                    } else {
                        scancode::Linux::KeyC
                    }]);
                    source.set_enter_binds(HashMap::from([(
                        lan_mouse_ipc::Position::Left,
                        vec![if latest {
                            scancode::Linux::KeyF
                        } else {
                            scancode::Linux::KeyE
                        }],
                    )]));
                    source.set_remap(KeyRemap::new(
                        HashMap::from([(
                            scancode::Linux::KeyA,
                            if latest {
                                scancode::Linux::KeyC
                            } else {
                                scancode::Linux::KeyB
                            },
                        )]),
                        vec![],
                    ));
                    source.set_scroll_invert(ScrollInvert::new(latest, !latest));
                }
                let CaptureRequest::Settings(marker) = requests.recv().await.unwrap() else {
                    panic!()
                };
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                // Dequeued but not taken: source edits still merge into this snapshot.
                source.set_release_bind(vec![scancode::Linux::KeyZ]);
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                let settings = marker.borrow_mut().take().unwrap();
                assert_eq!(settings.release_bind, Some(vec![scancode::Linux::KeyZ]));
                assert_eq!(settings.jail_bind, Some(vec![scancode::Linux::KeyD]));
                assert_eq!(
                    settings
                        .enter_binds
                        .as_ref()
                        .unwrap()
                        .get(&lan_mouse_ipc::Position::Left),
                    Some(&vec![scancode::Linux::KeyF])
                );
                assert!(settings.remap.as_ref().unwrap().same_rules(&KeyRemap::new(
                    HashMap::from([(scancode::Linux::KeyA, scancode::Linux::KeyC)]),
                    vec![]
                )));
                assert_eq!(settings.scroll_invert, Some(ScrollInvert::new(true, false)));
                // A live handler may hold the empty marker while awaiting native
                // cleanup. The new edit needs a fresh notification, not a write
                // into that consumed marker.
                source.set_release_bind(vec![scancode::Linux::KeyY]);
                let CaptureRequest::Settings(next) = requests.recv().await.unwrap() else {
                    panic!()
                };
                assert!(!Rc::ptr_eq(&marker, &next));
                assert!(marker.borrow().is_none());
                assert_eq!(
                    next.borrow().as_ref().unwrap().release_bind,
                    Some(vec![scancode::Linux::KeyY])
                );
                assert_eq!(settings.release_bind, Some(vec![scancode::Linux::KeyZ]));
                drop(next);
                for boundary in 0..4 {
                    source.set_release_bind(vec![scancode::Linux::KeyA]);
                    match boundary {
                        0 => source.release(),
                        1 => source.create(1, lan_mouse_ipc::Position::Left, CaptureType::Default),
                        2 => source.destroy(1),
                        3 => source.reenable(),
                        _ => unreachable!(),
                    }
                    source.set_release_bind(vec![scancode::Linux::KeyB]);
                    let CaptureRequest::Settings(first) = requests.recv().await.unwrap() else {
                        panic!()
                    };
                    let control = requests.recv().await.unwrap();
                    assert!(matches!(
                        (&control, boundary),
                        (CaptureRequest::Release(..), 0)
                            | (CaptureRequest::Create(..), 1)
                            | (CaptureRequest::Destroy(..), 2)
                            | (CaptureRequest::Reenable(..), 3)
                    ));
                    let CaptureRequest::Settings(last) = requests.recv().await.unwrap() else {
                        panic!()
                    };
                    assert!(!Rc::ptr_eq(&first, &last));
                    assert_eq!(
                        first.borrow().as_ref().unwrap().release_bind,
                        Some(vec![scancode::Linux::KeyA])
                    );
                    assert_eq!(
                        last.borrow().as_ref().unwrap().release_bind,
                        Some(vec![scancode::Linux::KeyB])
                    );
                    assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn settings_during_remap_cleanup_keep_a_fresh_notification() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let clients = ClientManager::default();
            let handle = clients.add_client(); clients.activate_client(handle);
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients);
            let sender = conn.sender();
            let transport = Arc::new(RefusedConnection { stall_send: true, ..Default::default() });
            sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
            let (request_tx, mut requests) = channel(); let (_events, event_rx) = channel();
            let mut source = Capture {
                cancellation_token: CancellationToken::new(), reenable_pending: Default::default(),
                release_pending: Default::default(), settings_pending: Default::default(),
                request_tx, event_rx, task: spawn_local(async {}),
            };
            source.set_release_bind(vec![scancode::Linux::KeyA]);
            source.set_remap(Default::default());
            let CaptureRequest::Settings(marker) = requests.recv().await.unwrap() else { panic!() };
            let snapshot = marker.borrow_mut().take().unwrap();
            let (event_tx, _events) = channel(); let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: None, active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: KeyRemap::new(HashMap::from([(scancode::Linux::KeyA, scancode::Linux::KeyB)]), vec![]),
                scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5, pending_modifiers: None,
            };
            let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
            let next;
            {
                let apply = task.apply_live_settings(&mut capture, snapshot);
                tokio::pin!(apply);
                let edit = async {
                    while transport.sent.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
                    source.set_release_bind(vec![scancode::Linux::KeyC]);
                    source.set_scroll_invert(ScrollInvert::new(true, true));
                    let CaptureRequest::Settings(next) = requests.recv().await.unwrap() else { panic!() };
                    assert!(!Rc::ptr_eq(&marker, &next));
                    assert!(marker.borrow().is_none());
                    assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                    next
                };
                tokio::pin!(edit);
                next = tokio::select! { _ = &mut apply => panic!("peer cleanup must remain pending"), next = &mut edit => next };
                tokio::time::advance(Duration::from_millis(100)).await;
                apply.await.unwrap();
            }
            assert_eq!(*task.release_bind.borrow(), vec![scancode::Linux::KeyA]);
            let settings = next.borrow_mut().take().unwrap();
            task.apply_live_settings(&mut capture, settings).await.unwrap();
            assert_eq!(*task.release_bind.borrow(), vec![scancode::Linux::KeyC]);
            assert_eq!(task.scroll_invert, ScrollInvert::new(true, true));
            capture.terminate().await.unwrap();
            sender.terminate().await;
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reapplying_remap_rules_preserves_active_chord() {
        for (chord, pending) in [(true, false), (true, true), (false, false)] {
            check_remap_update(false, chord, pending).await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn changing_remap_rules_releases_old_capture_before_switching() {
        for chord in [false, true] {
            check_remap_update(true, chord, false).await;
        }
    }

    async fn check_remap_update(changed: bool, chord: bool, pending: bool) {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let clients = ClientManager::default();
            let handle = clients.add_client(); clients.activate_client(handle);
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients);
            let sender = conn.sender();
            let transport = Arc::new(RefusedConnection { succeed_send: true, ..Default::default() });
            sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
            let rules = || if chord {
                KeyRemap::new(Default::default(), vec![crate::remap::ChordRemap {
                    modifier: scancode::Linux::KeyLeftMeta, trigger: scancode::Linux::KeyTab,
                    to: scancode::Linux::KeyLeftAlt,
                }])
            } else {
                KeyRemap::new(HashMap::from([(scancode::Linux::KeyLeftMeta, scancode::Linux::KeyLeftCtrl)]), vec![])
            };
            let (event_tx, mut events) = channel(); let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: None, active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: rules(), scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5, pending_modifiers: None,
            };
            let key = |key, state| Event::Keyboard(KeyboardEvent::Key { time: 0, key: key as u32, state });
            let mut downs = task.remap.apply(key(scancode::Linux::KeyLeftMeta, 1));
            if chord {
                assert!(downs.is_empty());
                if !pending {
                    downs = task.remap.apply(key(scancode::Linux::KeyTab, 1));
                    assert!(downs.iter().any(|event| *event == key(scancode::Linux::KeyLeftAlt, 1)));
                }
            } else {
                assert_eq!(downs, vec![key(scancode::Linux::KeyLeftCtrl, 1)]);
            }
            for event in downs { task.conn.send(ProtoEvent::Input(event), handle).await.unwrap(); }
            let sent_before = transport.sent.lock().unwrap().len();
            let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
            task.apply_live_settings(&mut capture, CaptureSettings {
                release_bind: Some(vec![scancode::Linux::KeyA]), jail_bind: Some(vec![scancode::Linux::KeyB]),
                enter_binds: Some(HashMap::from([(lan_mouse_ipc::Position::Left, vec![scancode::Linux::KeyC])])),
                remap: Some(Box::new(if changed { Default::default() } else { rules() })),
                scroll_invert: Some(ScrollInvert::new(true, false)),
            }).await.unwrap();
            assert_eq!(*task.release_bind.borrow(), vec![scancode::Linux::KeyA]);
            assert_eq!(*task.jail_bind.borrow(), vec![scancode::Linux::KeyB]);
            assert_eq!(task.enter_binds.get(&lan_mouse_ipc::Position::Left), Some(&vec![scancode::Linux::KeyC]));
            assert_eq!(task.scroll_invert, ScrollInvert::new(true, false));
            if changed {
                assert!(task.active_client.is_none(), "old capture must be released before new rules become active");
                assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle));
                let frames: Vec<_> = transport.sent.lock().unwrap().iter().map(|bytes| lan_mouse_proto::decode_event_frame(bytes).unwrap()).collect();
                assert!(matches!(frames.last(), Some(ProtoEvent::Leave(..))));
                assert!(task.remap.is_empty());
            } else {
                assert_eq!(task.active_client, Some(handle));
                let expected = if pending { None } else if chord { Some(scancode::Linux::KeyLeftAlt) } else { Some(scancode::Linux::KeyLeftCtrl) };
                assert_eq!(task.remap.release_key(scancode::Linux::KeyLeftMeta), expected, "same rules must preserve held override or pending chord");
                assert_eq!(transport.sent.lock().unwrap().len(), sent_before);
                assert!(futures::FutureExt::now_or_never(events.recv()).is_none());
            }
            capture.terminate().await.unwrap();
            sender.terminate().await;
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn capture_release_flood_keeps_one_request() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (request_tx, mut requests) = channel();
                let (_events, event_rx) = channel();
                let mut capture = Capture {
                    cancellation_token: CancellationToken::new(),
                    reenable_pending: Default::default(),
                    release_pending: Default::default(),
                    settings_pending: Default::default(),
                    request_tx,
                    event_rx,
                    task: spawn_local(async {}),
                };
                for _ in 0..10_000 {
                    capture.release();
                }
                let request = requests.recv().await.unwrap();
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                capture.release();
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                drop(request);
                capture.release();
                assert!(matches!(
                    requests.recv().await.unwrap(),
                    CaptureRequest::Release(_)
                ));
                for boundary in 0..8 {
                    capture.release();
                    match boundary {
                        0 => capture.create(1, lan_mouse_ipc::Position::Left, CaptureType::Default),
                        1 => capture.destroy(1),
                        2 => capture.reenable(),
                        3 => capture.set_release_bind(vec![]),
                        4 => capture.set_jail_bind(vec![]),
                        5 => capture.set_enter_binds(Default::default()),
                        6 => capture.set_remap(Default::default()),
                        7 => capture.set_scroll_invert(Default::default()),
                        _ => unreachable!(),
                    }
                    capture.release();
                    capture.release();
                    let CaptureRequest::Release(first) = requests.recv().await.unwrap() else {
                        panic!()
                    };
                    let barrier = requests.recv().await.unwrap();
                    assert!(matches!(
                        (&barrier, boundary),
                        (CaptureRequest::Create(..), 0)
                            | (CaptureRequest::Destroy(..), 1)
                            | (CaptureRequest::Reenable(..), 2)
                            | (CaptureRequest::Settings(..), 3..=7)
                    ));
                    let CaptureRequest::Release(last) = requests.recv().await.unwrap() else {
                        panic!()
                    };
                    assert!(!Rc::ptr_eq(&first, &last));
                    assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn capture_release_request_retains_admission_through_peer_cleanup() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let clients = ClientManager::default();
            let handle = clients.add_client(); clients.activate_client(handle);
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients);
            let sender = conn.sender();
            let transport = Arc::new(RefusedConnection { stall_send: true, ..Default::default() });
            sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
            let (request_tx, mut requests) = channel();
            let (_events, event_rx) = channel();
            let source = Capture {
                cancellation_token: CancellationToken::new(), reenable_pending: Default::default(),
                release_pending: Default::default(), settings_pending: Default::default(), request_tx, event_rx, task: spawn_local(async {}),
            };
            source.release();
            let CaptureRequest::Release(release) = requests.recv().await.unwrap() else { panic!() };
            let pending = Rc::downgrade(&release);
            let (event_tx, mut events) = channel(); let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: None, active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: Default::default(), scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5, pending_modifiers: None,
            };
            let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
            let cancellation = task.cancellation_token.clone();
            {
                let work = task.release_requested(&mut capture, release);
                tokio::pin!(work);
                let control = async {
                    while transport.sent.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
                    assert!(pending.upgrade().is_some(), "peer cleanup still owns admission");
                    for _ in 0..10_000 { source.release(); }
                    assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                    cancellation.cancel();
                };
                tokio::pin!(control);
                tokio::select! {
                    _ = &mut work => panic!("cleanup must wait for control"),
                    _ = &mut control => { work.await.unwrap(); },
                }
            }
            assert!(pending.upgrade().is_none());
            assert!(task.active_client.is_none());
            // Delayed hook feedback must not suppress a release for a new session.
            source.release();
            assert!(matches!(requests.recv().await.unwrap(), CaptureRequest::Release(_)));
            assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle));
            capture.terminate().await.unwrap();
            sender.terminate().await;
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn capture_reenable_flood_keeps_one_request() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (request_tx, mut requests) = channel();
                let (_events, event_rx) = channel();
                let capture = Capture {
                    cancellation_token: CancellationToken::new(),
                    reenable_pending: Default::default(),
                    release_pending: Default::default(),
                    settings_pending: Default::default(),
                    request_tx,
                    event_rx,
                    task: spawn_local(async {}),
                };
                for _ in 0..10_000 {
                    capture.reenable();
                }
                let request = requests.recv().await.unwrap();
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                capture.reenable();
                assert!(
                    futures::FutureExt::now_or_never(requests.recv()).is_none(),
                    "dequeued request still owns the attempt"
                );
                drop(request);
                capture.reenable();
                assert!(matches!(
                    requests.recv().await.unwrap(),
                    CaptureRequest::Reenable(_)
                ));
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn capture_retry_status_and_active_backend_keep_attempt_reserved() {
        use crate::client::ClientManager;
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), ClientManager::default());
            let sender = conn.sender();
            let source_conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), ClientManager::default());
            let source_sender = source_conn.sender();
            let mut source = Capture::new(Some(input_capture::Backend::Dummy), source_conn, vec![], vec![], Default::default(), Default::default(), Default::default(), Default::default());
            let (tx, mut requests) = channel();
            let original = std::mem::replace(&mut source.request_tx, tx);
            source.reenable();
            let CaptureRequest::Reenable(retry) = requests.recv().await.unwrap() else { panic!() };
            let (event_tx, mut events) = channel();
            let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: Some(retry), active_client: None, backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: Default::default(), scroll_invert: Default::default(), state: Default::default(),
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5, pending_modifiers: None,
            };
            let cancellation = task.cancellation_token.clone();
            {
                let run = task.do_capture();
                tokio::pin!(run);
                let enabled = tokio::select! { _ = &mut run => panic!("backend must stay active"), e = events.recv() => e.unwrap() };
                assert!(matches!(enabled, ICaptureEvent::CaptureEnabled(Some(_), false)));
                drop(enabled);
                source.reenable();
                assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
                cancellation.cancel();
                assert!(run.await.is_ok());
            }
            report_capture_exit(&task.event_tx, &Ok(()), task.retry.take());
            source.reenable();
            assert!(futures::FutureExt::now_or_never(requests.recv()).is_none(), "queued Disabled retains the completed attempt");
            let disabled = events.recv().await.unwrap();
            assert!(matches!(disabled, ICaptureEvent::CaptureDisabled(Some(_))));
            source.reenable();
            assert!(futures::FutureExt::now_or_never(requests.recv()).is_none());
            drop(disabled);
            source.reenable();
            let CaptureRequest::Reenable(retry) = requests.recv().await.unwrap() else { panic!() };
            let error = Err(CaptureError::ActivationClosed.into());
            report_capture_exit(&task.event_tx, &error, Some(retry));
            let failed = events.recv().await.unwrap();
            assert!(matches!(failed, ICaptureEvent::CaptureFailed(_, Some(_))));
            source.reenable();
            assert!(futures::FutureExt::now_or_never(requests.recv()).is_none(), "held failure retains admission");
            drop(failed);
            source.reenable();
            assert!(matches!(requests.recv().await.unwrap(), CaptureRequest::Reenable(_)));
            source.request_tx = original;
            source.terminate().await;
            source_sender.terminate().await;
            sender.terminate().await;
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn release_and_termination_share_one_progress_timer_and_keep_all_errors() {
        struct Owner<'a>(&'a Cell<bool>);
        impl Drop for Owner<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        let (tx, mut events) = channel();
        let (release_done, release_wait) = tokio::sync::oneshot::channel();
        let (terminate_done, terminate_wait) = tokio::sync::oneshot::channel();
        let (terminate_started, started_wait) = tokio::sync::oneshot::channel();
        let dropped = Cell::new(false);
        let owner = Owner(&dropped);
        let retry = Rc::new(CaptureRetryLease);
        let pending = Rc::downgrade(&retry);
        let wait = await_capture_cleanup(
            &tx,
            Some(retry),
            "activation stream closed unexpectedly",
            async {
                let _owner = owner;
                let primary = Err(CaptureError::ActivationClosed.into());
                release_wait.await.unwrap();
                let result = capture_result_after_cleanup(
                    primary,
                    Err(CaptureError::Io(std::io::Error::other("release failure"))),
                    "native release",
                );
                terminate_started.send(()).unwrap();
                terminate_wait.await.unwrap();
                capture_result_after_termination(
                    result,
                    Err(CaptureError::Io(std::io::Error::other(
                        "termination failure",
                    ))),
                )
            },
        );
        tokio::pin!(wait);
        let notice = tokio::time::timeout(Duration::from_millis(650), async {
            tokio::select! {
                _ = &mut wait => panic!("release must remain pending"),
                event = events.recv() => event.unwrap(),
            }
        })
        .await
        .unwrap();
        assert!(
            matches!(&notice, ICaptureEvent::CaptureCleanupPending(reason, _retry) if reason.contains("activation stream"))
        );
        assert!(!dropped.get());
        release_done.send(()).unwrap();
        tokio::select! {
            _ = &mut wait => panic!("termination must remain pending"),
            started = started_wait => started.unwrap(),
        }
        tokio::select! {
            _ = &mut wait => panic!("termination must remain pending"),
            _ = events.recv() => panic!("second stage must not repeat progress"),
            _ = tokio::time::sleep(Duration::from_millis(350)) => {},
        }
        assert!(!dropped.get());
        terminate_done.send(()).unwrap();
        let result = wait.await;
        assert!(dropped.get());
        assert!(
            pending.upgrade().is_some(),
            "held progress feedback retains the retry after cleanup"
        );
        drop(notice);
        assert!(pending.upgrade().is_none());
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains("activation stream"));
        assert!(message.contains("native release also failed"));
        assert!(message.contains("release failure"));
        assert!(message.contains("backend termination also failed"));
        assert!(message.contains("termination failure"));
        report_capture_exit(&tx, &result, None);
        assert!(
            matches!(events.recv().await.unwrap(), ICaptureEvent::CaptureFailed(message, _retry) if message.contains("release failure"))
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), events.recv())
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fatal_release_cancels_original_before_wait_and_preserves_late_replacement() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new()
            .run_until(async {
                for native_error in [false, true] {
                    let clients = ClientManager::default();
                    let handle = clients.add_client();
                    clients.activate_client(handle);
                    let other = clients.add_client();
                    clients.activate_client(other);
                    let token = clients.target_token(handle).unwrap();
                    let other_token = clients.target_token(other).unwrap();
                    let conn = LanMouseConnection::new(
                        Certificate::generate_self_signed(vec![]).unwrap(),
                        clients.clone(),
                    );
                    let sender = conn.sender();
                    let old = Arc::new(RefusedConnection::default());
                    let healthy = Arc::new(RefusedConnection::default());
                    sender
                        .install_test_connection(
                            handle,
                            "127.0.0.1:2".parse().unwrap(),
                            old.clone(),
                        )
                        .await;
                    sender
                        .install_test_connection(
                            other,
                            "127.0.0.1:3".parse().unwrap(),
                            healthy.clone(),
                        )
                        .await;
                    let revision = conn.capture_revision(handle).unwrap();
                    let cleanup = conn.prepare_cleanup(handle).unwrap();
                    let (done, receiver) = tokio::sync::oneshot::channel();
                    let started = Cell::new(false);
                    let release = release_native_capture(
                        &conn,
                        Some((handle, revision)),
                        Some(&cleanup),
                        true,
                        async {
                            assert!(token.is_cancelled()); // cancellation precedes native future's first poll.
                            assert!(clients.active_addr(handle).is_none());
                            started.set(true);
                            receiver.await.unwrap();
                            if native_error {
                                Err(CaptureError::Io(std::io::Error::other(
                                    "native release failed",
                                )))
                            } else {
                                Ok(())
                            }
                        },
                    );
                    tokio::pin!(release);
                    tokio::select! {
                        _ = &mut release => panic!("native release must still be pending"),
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {},
                    }
                    assert!(started.get());
                    assert!(token.is_cancelled());
                    assert!(old.closed.load(std::sync::atomic::Ordering::SeqCst));
                    assert!(!other_token.is_cancelled());
                    assert!(!healthy.closed.load(std::sync::atomic::Ordering::SeqCst));
                    let replacement = Arc::new(RefusedConnection::default());
                    sender
                        .install_test_connection(
                            handle,
                            "127.0.0.1:2".parse().unwrap(),
                            replacement.clone(),
                        )
                        .await;
                    let fresh = clients.target_token(handle).unwrap();
                    done.send(()).unwrap();
                    assert_eq!(release.await.is_err(), native_error);
                    assert!(!fresh.is_cancelled());
                    assert!(clients.active_addr(handle).is_some());
                    assert!(!replacement.closed.load(std::sync::atomic::Ordering::SeqCst));
                    assert!(old.sent.lock().unwrap().is_empty());
                    sender.terminate().await;
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_capture_cleanup_reports_progress_and_retains_owner_until_completion() {
        struct CleanupGuard<'a>(&'a Cell<bool>);
        impl Drop for CleanupGuard<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        for primary_error in [false, true] {
            for cleanup_error in [false, true] {
                let (tx, mut events) = channel();
                let (done, receiver) = tokio::sync::oneshot::channel();
                let finished = Cell::new(false);
                let dropped = Cell::new(false);
                let guard = CleanupGuard(&dropped);
                let wait = async {
                    let result = if primary_error {
                        Err(CaptureError::ActivationClosed.into())
                    } else {
                        Ok(())
                    };
                    let result = await_capture_termination(&tx, None, result, async move {
                        let _guard = guard;
                        receiver.await.unwrap();
                        if cleanup_error {
                            Err(CaptureError::Io(std::io::Error::other("cleanup failed")))
                        } else {
                            Ok(())
                        }
                    })
                    .await;
                    finished.set(true);
                    report_capture_exit(&tx, &result, None);
                };
                tokio::pin!(wait);
                let notice = tokio::time::timeout(Duration::from_millis(650), async {
                    tokio::select! {
                        _ = &mut wait => panic!("cleanup must remain pending"),
                        event = events.recv() => event.unwrap(),
                    }
                })
                .await
                .unwrap();
                assert!(
                    matches!(notice, ICaptureEvent::CaptureCleanupPending(reason, _retry) if
                    reason.contains(if primary_error { "activation stream" } else { "termination has not completed" }))
                );
                assert!(!finished.get());
                assert!(!dropped.get()); // no cancel/drop/replacement of pending cleanup.
                assert!(
                    tokio::time::timeout(Duration::from_millis(10), events.recv())
                        .await
                        .is_err()
                );
                done.send(()).unwrap();
                wait.await;
                assert!(finished.get());
                assert!(dropped.get());
                if primary_error || cleanup_error {
                    let event = events.recv().await.unwrap();
                    assert!(
                        matches!(event, ICaptureEvent::CaptureFailed(message, _retry) if
                        (!primary_error || message.contains("activation stream")) &&
                        (!cleanup_error || message.contains("cleanup failed")))
                    );
                }
                assert!(
                    tokio::time::timeout(Duration::from_millis(10), events.recv())
                        .await
                        .is_err()
                );
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completed_capture_cleanup_emits_no_pending_notice() {
        let (tx, mut events) = channel();
        let result = await_capture_termination(
            &tx,
            None,
            Err(CaptureError::ActivationClosed.into()),
            async { Ok(()) },
        )
        .await;
        report_capture_exit(&tx, &result, None);
        assert!(matches!(
            events.recv().await.unwrap(),
            ICaptureEvent::CaptureFailed(_, _retry)
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), events.recv())
                .await
                .is_err()
        );
    }

    #[test]
    fn capture_exit_preserves_primary_and_cleanup_failures() {
        let result = Err(CaptureError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "barrier creation failed",
        ))
        .into());
        let termination = Err(CaptureError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "worker cleanup timed out",
        )));
        let result = capture_result_after_termination(result, termination).unwrap_err();
        assert!(result.to_string().contains("worker cleanup timed out"));
        assert!(result.to_string().contains("barrier creation failed"));
        for (failed, cleanup_failed) in [(false, false), (true, false), (false, true)] {
            let result = if failed {
                Err(CaptureError::ActivationClosed.into())
            } else {
                Ok(())
            };
            let cleanup = if cleanup_failed {
                Err(CaptureError::EndOfStream)
            } else {
                Ok(())
            };
            let result = capture_result_after_termination(result, cleanup);
            match (failed, cleanup_failed) {
                (false, false) => assert!(result.is_ok()),
                (true, false) => assert!(matches!(
                    result,
                    Err(InputCaptureError::Capture(CaptureError::ActivationClosed))
                )),
                (false, true) => assert!(matches!(
                    result,
                    Err(InputCaptureError::Capture(CaptureError::EndOfStream))
                )),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn every_capture_exit_error_notifies_once_and_success_is_quiet() {
        let (tx, mut events) = channel();
        for result in [
            Err::<(), InputCaptureError>(
                input_capture::CaptureCreationError::NoAvailableBackend.into(),
            ),
            Err(CaptureError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "barrier creation failed",
            ))
            .into()),
            Err(CaptureError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "capture EOF",
            ))
            .into()),
            Err(CaptureError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "worker cleanup timed out",
            ))
            .into()),
        ] {
            let expected = result.as_ref().unwrap_err().to_string();
            report_capture_exit(&tx, &result, None);
            assert!(
                matches!(events.recv().await.unwrap(), ICaptureEvent::CaptureFailed(message, _retry) if message == expected)
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(10), events.recv())
                    .await
                    .is_err()
            );
        }
        report_capture_exit(&tx, &Ok(()), None);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), events.recv())
                .await
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn capture_eof_cleans_active_session_and_reports_idle_failure() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new()
            .run_until(async {
            for active in [false, true] {
            let clients = ClientManager::default(); let handle = clients.add_client(); clients.activate_client(handle);
            let token = clients.target_token(handle).unwrap();
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients.clone());
            let sender = conn.sender();
            let transport = Arc::new(RefusedConnection::default());
            sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
            let (event_tx, mut events) = channel(); let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: None,
                active_client: active.then_some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: KeyRemap::new(Default::default(), vec![crate::remap::ChordRemap {
                    modifier: scancode::Linux::KeyLeftMeta, trigger: scancode::Linux::KeyTab, to: scancode::Linux::KeyLeftAlt,
                }]),
                scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5,
                pending_modifiers: Some(KeyboardEvent::Modifiers { depressed: 64, latched: 0, locked: 0, group: 0 }),
            };
            assert!(task.remap.apply(Event::Keyboard(KeyboardEvent::Key { time: 0, key: scancode::Linux::KeyLeftMeta as u32, state: 1 })).is_empty());
            let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
            let result = task.capture_stream_ended();
            let result = task.finish_capture_session(&mut capture, result).await;
            report_capture_exit(&task.event_tx, &result, None);
            assert!(matches!(result, Err(InputCaptureError::Capture(CaptureError::Io(error))) if error.kind() == std::io::ErrorKind::UnexpectedEof));
            assert!(task.active_client.is_none());
            assert!(task.pending_modifiers.is_none());
            assert_eq!(task.state, State::WaitingForAck);
            assert_eq!(token.is_cancelled(), active);
            assert_eq!(clients.active_addr(handle).is_none(), active);
            assert_eq!(task.remap.release_key(scancode::Linux::KeyLeftMeta), Some(scancode::Linux::KeyLeftMeta));
            assert!(transport.sent.lock().unwrap().is_empty());
            if active {
                assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle));
            }
            assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::CaptureFailed(message, _retry) if message.contains("stream closed unexpectedly")));
            assert!(tokio::time::timeout(Duration::from_millis(10), events.recv()).await.is_err());
            // EOF during requested shutdown remains successful; service shutdown owns connection cleanup.
            task.cancellation_token.cancel();
            assert!(task.capture_stream_ended().is_ok());
            sender.terminate().await;
            }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fatal_capture_abort_preserves_replacement_and_never_waits_for_close() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let conn = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = conn.sender();
                let old = Arc::new(RefusedConnection::default());
                sender
                    .install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), old.clone())
                    .await;
                let revision = conn.capture_revision(handle).unwrap();
                let cleanup = conn.prepare_cleanup(handle).unwrap();
                // A replacement may arrive while native release is awaited.
                clients.invalidate_target(handle);
                let replacement = Arc::new(RefusedConnection::default());
                sender
                    .install_test_connection(
                        handle,
                        "127.0.0.1:2".parse().unwrap(),
                        replacement.clone(),
                    )
                    .await;
                let fresh = clients.target_token(handle).unwrap();
                conn.abort_capture(handle, revision, Some(&cleanup));
                assert!(!fresh.is_cancelled());
                assert!(!replacement.closed.load(std::sync::atomic::Ordering::SeqCst));
                assert!(clients.active_addr(handle).is_some());
                tokio::time::timeout(Duration::from_millis(100), async {
                    while !old.closed.load(std::sync::atomic::Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                // Current-session fatal abort also returns without waiting for close.
                let stalled = Arc::new(RefusedConnection {
                    stall_close: true,
                    ..Default::default()
                });
                sender
                    .install_test_connection(
                        handle,
                        "127.0.0.1:2".parse().unwrap(),
                        stalled.clone(),
                    )
                    .await;
                let revision = conn.capture_revision(handle).unwrap();
                let cleanup = conn.prepare_cleanup(handle).unwrap();
                let token = clients.target_token(handle).unwrap();
                tokio::time::timeout(Duration::from_millis(50), async {
                    conn.abort_capture(handle, revision, Some(&cleanup));
                })
                .await
                .unwrap();
                assert!(token.is_cancelled());
                assert!(clients.active_addr(handle).is_none());
                sender.terminate().await;
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_release_error_aborts_pinned_peer_after_active_handle_is_taken() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let clients = ClientManager::default();
            let handle = clients.add_client(); clients.activate_client(handle);
            let other = clients.add_client(); clients.activate_client(other);
            let other_token = clients.target_token(other).unwrap();
            let old_token = clients.target_token(handle).unwrap();
            let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients.clone());
            let sender = conn.sender();
            let transport = Arc::new(RefusedConnection { stall_close: true, ..Default::default() });
            let healthy = Arc::new(RefusedConnection::default());
            sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
            sender.install_test_connection(other, "127.0.0.1:3".parse().unwrap(), healthy.clone()).await;
            let (event_tx, _events) = channel(); let (_requests, request_rx) = channel();
            let mut task = CaptureTask {
                retry: None,
                active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: CancellationToken::new(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: Default::default(), scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5, pending_modifiers: None,
            };
            let active = task.active_client.take();
            let abort = active.and_then(|h| task.conn.capture_revision(h).map(|revision| (h, revision)));
            let cleanup = active.and_then(|h| task.conn.prepare_cleanup(h));
            let result = tokio::time::timeout(Duration::from_millis(50), release_native_capture(&task.conn, abort, cleanup.as_ref(), false, std::future::ready(
                Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "native release failed").into())))).await.unwrap();
            assert!(matches!(result, Err(CaptureError::Io(error)) if error.kind() == std::io::ErrorKind::TimedOut));
            assert!(task.active_client.is_none());
            assert!(old_token.is_cancelled());
            assert!(clients.active_addr(handle).is_none());
            assert!(!other_token.is_cancelled());
            assert!(clients.active_addr(other).is_some());
            assert!(!healthy.closed.load(std::sync::atomic::Ordering::SeqCst));
            assert!(transport.sent.lock().unwrap().is_empty()); // failure sends no stale cleanup input.
            sender.terminate().await;
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stalled_input_releases_on_deadline_and_shutdown_cancels_without_waiting() {
        use crate::{client::ClientManager, connect::tests::RefusedConnection};
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            for shutdown in [false, true] {
                let clients = ClientManager::default(); let handle = clients.add_client(); clients.activate_client(handle);
                let conn = LanMouseConnection::new(Certificate::generate_self_signed(vec![]).unwrap(), clients.clone());
                let sender = conn.sender();
                let transport = Arc::new(RefusedConnection { stall_send: true, stall_close: true, ..Default::default() });
                sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), transport.clone()).await;
                let (event_tx, mut events) = channel(); let (requests, request_rx) = channel();
                let token = CancellationToken::new();
                let mut task = CaptureTask {
                    retry: None,
                    active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                    cancellation_token: token.clone(), captures: vec![(handle, Position::Left, CaptureType::Default)], conn,
                    event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                    remap: Default::default(), scroll_invert: Default::default(), state: State::Sending,
                    jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                    window_identifier: Default::default(), enter_t: 0.5,
                    pending_modifiers: Some(KeyboardEvent::Modifiers { depressed: 64, latched: 0, locked: 0, group: 0 }),
                };
                let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
                capture.create(handle, Position::Left).await.unwrap();
                tokio::time::timeout(Duration::from_millis(700), async {
                    let session = task.do_capture_session(&mut capture); tokio::pin!(session);
                    let control = async {
                        while transport.sent.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
                        if shutdown { token.cancel(); }
                        else {
                            requests.send(CaptureRequest::Release(Rc::new(CaptureReleaseLease))).unwrap();
                            loop { if matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle) { break; } }
                            // Dummy keeps emitting input after release. Those old
                            // events cannot send Enter or reconnect the failed peer.
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            token.cancel();
                        }
                    };
                    tokio::pin!(control);
                    tokio::select! {
                        result = &mut session => { assert!(shutdown); result.unwrap(); },
                        _ = &mut control => { session.await.unwrap(); },
                    }
                }).await.unwrap();
                assert!(task.active_client.is_none()); assert!(task.pending_modifiers.is_none());
                assert_eq!(task.state, State::WaitingForAck);
                assert_eq!(transport.sent.lock().unwrap().len(), 1); // no key-up reconnect/extra sends after failure.
                assert!(matches!(lan_mouse_proto::decode_event_frame(&transport.sent.lock().unwrap()[0]).unwrap(), ProtoEvent::Enter(..))); // actual input path, not empty-bind cleanup.
                if shutdown {
                    assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::CaptureBegin(..)));
                    assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle));
                } else {
                    assert!(matches!(futures::FutureExt::now_or_never(events.recv()).flatten(), Some(ICaptureEvent::Disconnected { handle: h }) if h == handle));
                }
                assert!(tokio::time::timeout(Duration::from_millis(10), events.recv()).await.is_err());
                let healthy = Arc::new(RefusedConnection { succeed_send: true, ..Default::default() });
                sender.install_test_connection(handle, "127.0.0.1:2".parse().unwrap(), healthy.clone()).await;
                task.active_client = Some(handle);
                task.cancellation_token = CancellationToken::new();
                task.release_capture(&mut capture, Some(0.25)).await.unwrap();
                let packets: Vec<_> = healthy.sent.lock().unwrap().iter().map(|bytes| lan_mouse_proto::decode_event_frame(bytes).unwrap()).collect();
                assert_eq!(packets.len(), 2);
                assert!(matches!(packets[0], ProtoEvent::Input(Event::Keyboard(KeyboardEvent::Modifiers { depressed: 0, latched: 0, locked: 0, group: 0 }))));
                assert!(matches!(packets[1], ProtoEvent::Leave(..)));
                assert!(task.active_client.is_none());
                capture.terminate().await.unwrap(); sender.terminate().await;
            }
        }).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn real_dtls_close_releases_idle_capture_without_input_or_leave() {
        use crate::{
            client::ClientManager,
            crypto,
            listen::{LanMouseListener, ListenEvent},
        };
        use std::sync::RwLock;
        use webrtc_dtls::crypto::Certificate;
        tokio::task::LocalSet::new().run_until(async {
            let clients = ClientManager::default();
            let handle = clients.add_client();
            let cert = Certificate::generate_self_signed(vec![]).unwrap();
            let keys = Arc::new(RwLock::new(HashMap::from([
                (crypto::certificate_fingerprint(&cert), "fixture".into())
            ])));
            let mut peer = LanMouseListener::new(0, Certificate::generate_self_signed(vec![]).unwrap(), keys).await.unwrap();
            clients.set_fix_ips(handle, vec!["127.0.0.1".parse().unwrap()]);
            clients.set_port(handle, peer.port());
            clients.activate_client(handle);
            let conn = LanMouseConnection::new(cert, clients.clone());
            let sender = conn.sender();
            assert!(sender.send(ProtoEvent::Ping, handle).await.is_err());
            let transport = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(ListenEvent::Accept { conn, .. }) = peer.next().await { break conn; }
                }
            }).await.unwrap();
            sender.clipboard_ready_signal().notified().await;
            let (event_tx, mut events) = channel();
            let (_requests, request_rx) = channel();
            let cancellation_token = CancellationToken::new();
            let mut task = CaptureTask {
                retry: None,
                active_client: Some(handle), backend: Some(input_capture::Backend::Dummy),
                cancellation_token: cancellation_token.clone(), captures: vec![], conn,
                event_tx, request_rx, release_bind: Default::default(), enter_binds: Default::default(),
                remap: Default::default(), scroll_invert: Default::default(), state: State::Sending,
                jail: Cell::new(false), jail_bind: Default::default(), jail_bind_prev_engaged: Cell::new(false),
                window_identifier: Default::default(), enter_t: 0.5,
                pending_modifiers: Some(KeyboardEvent::Modifiers { depressed: 64, latched: 0, locked: 0, group: 0 }),
            };
            let mut capture = InputCapture::new(Some(input_capture::Backend::Dummy), Default::default()).await.unwrap();
            // No backend barriers: no input events can drive a failed send/release.
            tokio::time::timeout(Duration::from_secs(5), async {
                let session = task.do_capture_session(&mut capture);
                tokio::pin!(session);
                tokio::select! {
                    result = &mut session => panic!("capture exited unexpectedly: {result:?}"),
                    _ = async {
                        assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::Connected { handle: h } if h == handle));
                        // Terminate the peer without ever sending Leave or Ack.
                        transport.close().await.unwrap();
                        assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::ClientLeft(h) if h == handle));
                        assert!(matches!(events.recv().await.unwrap(), ICaptureEvent::Disconnected { handle: h } if h == handle));
                    } => {}
                }
                cancellation_token.cancel();
                session.await.unwrap();
            }).await.unwrap();
            assert!(task.active_client.is_none());
            assert!(task.pending_modifiers.is_none());
            assert_eq!(task.state, State::WaitingForAck);
            assert!(clients.active_addr(handle).is_none());
            assert!(tokio::time::timeout(Duration::from_millis(10), events.recv()).await.is_err());
            capture.terminate().await.unwrap();
            sender.terminate().await;
            peer.terminate().await;
        }).await;
    }

    #[test]
    fn jail_bind_toggles_only_on_fresh_engagement() {
        // not engaged => jail unchanged
        assert!(!jail_bind_edge(false, false, false));
        // first press => toggles on
        assert!(jail_bind_edge(true, false, false));
        // repeat press (auto-repeat) => stays on, no re-toggle
        assert!(jail_bind_edge(true, true, true));
        // release => jail stays on
        assert!(jail_bind_edge(false, true, true));
        // next press => toggles off
        assert!(!jail_bind_edge(true, false, true));
    }
}
