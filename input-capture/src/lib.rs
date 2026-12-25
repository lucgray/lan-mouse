use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt::Display,
    sync::{Arc, Mutex},
    task::{Poll, ready},
};

use async_trait::async_trait;
use futures::StreamExt;
use futures_core::Stream;

use input_event::{Event, KeyboardEvent, scancode};

pub use error::{CaptureCreationError, CaptureError, InputCaptureError};

pub mod clipboard;
pub mod error;

#[cfg(any(windows, target_os = "macos"))]
mod enter_bind;

#[cfg(libei)]
mod libei;

#[cfg(target_os = "macos")]
mod macos;

#[cfg(layer_shell)]
mod layer_shell;

#[cfg(windows)]
mod windows;

#[cfg(any(windows, x11, test))]
mod hook_queue;

#[cfg(x11)]
mod x11;

/// fallback input capture (does not produce events)
mod dummy;

pub type CaptureHandle = u64;

#[derive(Clone, Debug, PartialEq)]
pub enum CaptureEvent {
    /// capture on this capture handle is now active. The `f64` is the
    /// normalized (`0.0..=1.0`) position along the crossed edge, so the
    /// receiving side can warp its cursor to the matching spot. Backends
    /// that can't determine it report `0.5` (the edge's midpoint).
    Begin(f64),
    /// The backend stopped capture, for example because critical input could not be queued.
    End,
    /// input event coming from capture handle
    Input(Event),
}

impl Display for CaptureEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CaptureEvent::Begin(t) => write!(f, "begin capture ({t:.2})"),
            CaptureEvent::End => write!(f, "end capture"),
            CaptureEvent::Input(e) => write!(f, "{e}"),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub enum Position {
    Left,
    Right,
    Top,
    Bottom,
}

impl Position {
    pub fn opposite(&self) -> Self {
        match self {
            Position::Left => Self::Right,
            Position::Right => Self::Left,
            Position::Top => Self::Bottom,
            Position::Bottom => Self::Top,
        }
    }
}

impl Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pos = match self {
            Position::Left => "left",
            Position::Right => "right",
            Position::Top => "top",
            Position::Bottom => "bottom",
        };
        write!(f, "{pos}")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Backend {
    #[cfg(libei)]
    InputCapturePortal,
    #[cfg(layer_shell)]
    LayerShell,
    #[cfg(x11)]
    X11,
    #[cfg(windows)]
    Windows,
    #[cfg(target_os = "macos")]
    MacOs,
    Dummy,
}

impl Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(libei)]
            Backend::InputCapturePortal => write!(f, "input-capture-portal"),
            #[cfg(layer_shell)]
            Backend::LayerShell => write!(f, "layer-shell"),
            #[cfg(x11)]
            Backend::X11 => write!(f, "X11"),
            #[cfg(windows)]
            Backend::Windows => write!(f, "windows"),
            #[cfg(target_os = "macos")]
            Backend::MacOs => write!(f, "MacOS"),
            Backend::Dummy => write!(f, "dummy"),
        }
    }
}

pub struct InputCapture {
    /// capture backend
    capture: Box<dyn Capture>,
    /// handles used only to return an incoming emulated pointer
    enter_only_handles: HashSet<CaptureHandle>,
    /// number of enter-only handles at each position
    enter_only_positions: HashMap<Position, usize>,
    /// keys pressed by active capture
    pressed_keys: HashSet<scancode::Linux>,
    /// map from position to ids
    position_map: HashMap<Position, Vec<CaptureHandle>>,
    /// map from id to position
    id_map: HashMap<CaptureHandle, Position>,
    /// pending events
    pending: VecDeque<(CaptureHandle, CaptureEvent)>,
}

#[derive(Clone, Debug)]
pub enum WindowIdentifier {
    Wayland(String),
    X11(u32),
}

#[cfg(libei)]
impl From<WindowIdentifier> for ashpd::WindowIdentifier {
    fn from(identifier: WindowIdentifier) -> Self {
        match identifier {
            WindowIdentifier::Wayland(handle) => {
                ashpd::WindowIdentifier::from_xdg_foreign_exported(handle)
            }
            WindowIdentifier::X11(_) => todo!(),
        }
    }
}

impl InputCapture {
    /// create a new client with the given id
    pub async fn create(&mut self, id: CaptureHandle, pos: Position) -> Result<(), CaptureError> {
        self.create_inner(id, pos, false).await
    }

    /// Create a capture used only to return an incoming emulated pointer.
    pub async fn create_enter_only(
        &mut self,
        id: CaptureHandle,
        pos: Position,
    ) -> Result<(), CaptureError> {
        self.create_inner(id, pos, true).await
    }

    async fn create_inner(
        &mut self,
        id: CaptureHandle,
        pos: Position,
        enter_only: bool,
    ) -> Result<(), CaptureError> {
        if let Some(&previous_pos) = self.id_map.get(&id) {
            if previous_pos == pos && self.enter_only_handles.contains(&id) == enter_only {
                log::debug!("capture {id} already exists at {pos}");
                return Ok(());
            }
            self.destroy(id).await?;
        }

        let new_position = !self.position_map.contains_key(&pos);
        if new_position {
            self.capture.create(pos).await?;
        }
        if enter_only && !self.enter_only_positions.contains_key(&pos) {
            if let Err(error) = self.capture.set_enter_only(pos, true).await {
                if new_position {
                    if let Err(cleanup_error) = self.capture.destroy(pos).await {
                        log::error!("failed to clean up capture {id}: {cleanup_error}");
                    }
                }
                return Err(error);
            }
        }
        self.id_map.insert(id, pos);
        self.position_map.entry(pos).or_default().push(id);
        if enter_only {
            self.enter_only_handles.insert(id);
            *self.enter_only_positions.entry(pos).or_default() += 1;
        }
        self.update_passthrough(pos);
        Ok(())
    }

    fn update_passthrough(&mut self, pos: Position) {
        let passive = self.position_map.get(&pos).is_some_and(|handles| {
            !handles.is_empty()
                && handles
                    .iter()
                    .all(|id| self.enter_only_handles.contains(id))
        });
        self.capture.set_passthrough(pos, passive);
    }

    /// destroy the client with the given id, if it exists
    pub async fn destroy(&mut self, id: CaptureHandle) -> Result<(), CaptureError> {
        let Some(pos) = self.id_map.remove(&id) else {
            log::debug!("capture {id} already removed");
            return Ok(());
        };
        // Events queued before removal must not reach a deleted or reused handle.
        self.pending.retain(|(handle, _)| *handle != id);

        let disable_enter_only = if self.enter_only_handles.remove(&id) {
            let count = self
                .enter_only_positions
                .get_mut(&pos)
                .expect("no enter-only count for this handle");
            *count -= 1;
            if *count == 0 {
                self.enter_only_positions.remove(&pos);
                true
            } else {
                false
            }
        } else {
            false
        };

        log::debug!("destroying capture {id} @ {pos}");
        let remaining = self.position_map.get_mut(&pos).expect("id vector");
        remaining.retain(|&i| i != id);
        log::debug!("remaining ids @ {pos}: {remaining:?}");
        let destroy_position = remaining.is_empty();
        if destroy_position {
            self.position_map.remove(&pos);
        }
        // Commit all routing state before the first native await. Errors must
        // not leave the removed id routable or resurrect its cached fanout.
        self.update_passthrough(pos);
        if disable_enter_only {
            self.capture.set_enter_only(pos, false).await?;
        }
        if destroy_position {
            log::debug!("destroying capture @ {pos} - no remaining ids");
            self.capture.destroy(pos).await?;
        }
        Ok(())
    }

    /// release mouse
    pub async fn release(&mut self) -> Result<(), CaptureError> {
        self.pending.clear();
        let result = self.capture.release().await;
        if result.is_ok() {
            self.pressed_keys.clear();
        }
        result
    }

    /// Arm passive return edges for a newly entered remote-control session.
    pub fn remote_enter(&mut self) -> Result<(), CaptureError> {
        self.capture.remote_enter()
    }

    /// release mouse, first warping the cursor to the normalized
    /// (`0.0..=1.0`) cross-axis position `t` along the edge it's
    /// currently captured at — so a peer that detected its own local
    /// crossing back can hand the cursor back at the matching spot.
    pub async fn release_to(&mut self, t: f64) -> Result<(), CaptureError> {
        self.pending.clear();
        let result = self.capture.release_to(t).await;
        if result.is_ok() {
            self.pressed_keys.clear();
        }
        result
    }

    /// Drain and return every key the capture has forwarded as
    /// down-but-not-up. The caller is expected to synthesize key-up
    /// events to the remote peer for each — otherwise the peer
    /// retains phantom-held keys after capture is released. The
    /// canonical case is the release-bind chord
    /// (Ctrl+Shift+Alt+Meta): the down events were sent while
    /// capture was active, but the matching up events arrive after
    /// the local tap has flipped to passthrough and never reach
    /// the peer.
    pub fn take_pressed_keys(&mut self) -> HashSet<scancode::Linux> {
        std::mem::take(&mut self.pressed_keys)
    }

    /// destroy the input capture
    pub async fn terminate(&mut self) -> Result<(), CaptureError> {
        self.capture.terminate().await
    }

    /// creates a new [`InputCapture`]
    pub async fn new(
        backend: Option<Backend>,
        window_identifier: Arc<Mutex<Option<WindowIdentifier>>>,
    ) -> Result<Self, CaptureCreationError> {
        let capture = create(backend, window_identifier).await?;
        Ok(Self {
            capture,
            enter_only_handles: Default::default(),
            enter_only_positions: Default::default(),
            id_map: Default::default(),
            pending: Default::default(),
            position_map: Default::default(),
            pressed_keys: HashSet::new(),
        })
    }

    /// check whether the given keys are pressed
    pub fn keys_pressed(&self, keys: &[scancode::Linux]) -> bool {
        keys.iter().all(|k| self.pressed_keys.contains(k))
    }

    /// Set the key binds that begin capture at the given position
    /// without the pointer having to cross the corresponding screen
    /// edge.
    ///
    /// A bind only takes effect while capture is inactive and while a
    /// client exists at that position — the resulting capture is
    /// indistinguishable from one started by an edge crossing.
    ///
    /// Backends that cannot observe key events while capture is
    /// inactive ignore this.
    pub fn set_enter_binds(&mut self, binds: HashMap<Position, Vec<scancode::Linux>>) {
        self.capture.set_enter_binds(binds);
    }

    pub fn shortcut_inhibit_missing(&self) -> bool {
        self.capture.shortcut_inhibit_missing()
    }

    fn update_pressed_keys(&mut self, key: u32, state: u8) {
        if let Ok(scancode) = scancode::Linux::try_from(key) {
            log::debug!("key: {key}, state: {state}, scancode: {scancode:?}");
            match state {
                1 => self.pressed_keys.insert(scancode),
                _ => self.pressed_keys.remove(&scancode),
            };
        }
    }
}

// Bound routing work per poll so control futures can run during native bursts.
const MAX_UNROUTABLE_EVENTS_PER_POLL: usize = 32;

impl Stream for InputCapture {
    type Item = Result<(CaptureHandle, CaptureEvent), CaptureError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if !self.pending.is_empty() && self.capture.pending_failure() {
            // A failed native queue invalidates already-expanded fanout too.
            self.pending.clear();
        }
        if let Some(e) = self.pending.pop_front() {
            return Poll::Ready(Some(Ok(e)));
        }

        let mut unroutable = 0;
        loop {
            // ready
            let event = ready!(self.capture.poll_next_unpin(cx));

            // stream closed
            let event = match event {
                Some(e) => e,
                None => return Poll::Ready(None),
            };

            // error occurred
            let (pos, event) = match event {
                Ok(e) => e,
                Err(e) => return Poll::Ready(Some(Err(e))),
            };
            let event_requires_enter_only = self.capture.last_event_requires_enter_only();

            // handle key presses
            if let CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key { key, state, .. })) =
                event
            {
                self.update_pressed_keys(key, state);
            }

            let handles = self
                .position_map
                .get(&pos)
                .map(|ids| {
                    route_handles(
                        ids,
                        &self.enter_only_handles,
                        &event,
                        event_requires_enter_only,
                    )
                })
                .unwrap_or_default();

            match handles.len() {
                0 => {
                    unroutable += 1;
                    if unroutable == MAX_UNROUTABLE_EVENTS_PER_POLL {
                        // Native readiness may not produce another wake. Arrange
                        // a continuation without draining the whole ready burst.
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    continue;
                }
                1 => return Poll::Ready(Some(Ok((handles[0], event)))),
                _ => {
                    for id in handles {
                        self.pending.push_back((id, event.clone()));
                    }

                    return Poll::Ready(Some(Ok(self.pending.pop_front().expect("event"))));
                }
            }
        }
    }
}

// async_trait 0.1.89 marks its generated futures `#[must_use]`, which
// clippy 1.99's double_must_use flags; the attribute is macro output,
// not ours, so allow it at the trait until the macro stops emitting it
#[allow(clippy::double_must_use)]
#[async_trait]
trait Capture: Stream<Item = Result<(Position, CaptureEvent), CaptureError>> + Unpin {
    /// Report a latched queue failure before wrapper fanout can deliver stale input.
    fn pending_failure(&self) -> bool {
        false
    }

    /// create a new client with the given id
    async fn create(&mut self, pos: Position) -> Result<(), CaptureError>;

    /// destroy the client with the given id, if it exists
    async fn destroy(&mut self, pos: Position) -> Result<(), CaptureError>;

    /// Mark a position as an incoming-pointer return edge.
    async fn set_enter_only(&mut self, pos: Position, enabled: bool) -> Result<(), CaptureError>;

    /// Set whether future crossings only notify an incoming peer to return.
    /// A regular outgoing handle at the same edge must retain normal capture.
    /// Backends without a separate passive edge need no additional state.
    fn set_passthrough(&mut self, _pos: Position, _enabled: bool) {}

    /// Backends with passive return edges may need to rearm without a new enter.
    fn remote_enter(&mut self) -> Result<(), CaptureError> {
        Ok(())
    }

    /// Whether the most recently yielded event must go only to enter-only handles.
    fn last_event_requires_enter_only(&self) -> bool {
        false
    }

    /// release mouse
    async fn release(&mut self) -> Result<(), CaptureError>;

    /// release, first warping the cursor to normalized cross-axis
    /// position `t` along the edge currently captured at. Best-effort:
    /// backends that can't warp just release, same as before this
    /// existed — the cursor stays wherever it already was.
    async fn release_to(&mut self, t: f64) -> Result<(), CaptureError>;

    /// destroy the input capture
    async fn terminate(&mut self) -> Result<(), CaptureError>;

    /// see [`InputCapture::set_enter_binds`]
    ///
    /// Implementing this is optional: a backend that cannot observe
    /// key events while capture is inactive (e.g. the input capture
    /// portal) keeps the default no-op, which leaves entering a
    /// client to edge crossings only.
    fn set_enter_binds(&mut self, _binds: HashMap<Position, Vec<scancode::Linux>>) {}

    fn shortcut_inhibit_missing(&self) -> bool {
        false
    }
}

fn route_handles(
    handles: &[CaptureHandle],
    enter_only_handles: &HashSet<CaptureHandle>,
    event: &CaptureEvent,
    event_requires_enter_only: bool,
) -> Vec<CaptureHandle> {
    if matches!(event, CaptureEvent::Begin(_)) && event_requires_enter_only {
        handles
            .iter()
            .copied()
            .filter(|handle| enter_only_handles.contains(handle))
            .collect()
    } else {
        handles.to_vec()
    }
}

async fn create_backend(
    backend: Backend,
    // only the libei backend consumes the identifier; other platforms
    // compile that branch out, leaving the parameter unused
    #[cfg_attr(not(libei), allow(unused_variables))] window_identifier: Arc<
        Mutex<Option<WindowIdentifier>>,
    >,
) -> Result<
    Box<dyn Capture<Item = Result<(Position, CaptureEvent), CaptureError>>>,
    CaptureCreationError,
> {
    match backend {
        #[cfg(libei)]
        Backend::InputCapturePortal => Ok(Box::new(
            libei::LibeiInputCapture::new(window_identifier).await?,
        )),
        #[cfg(layer_shell)]
        Backend::LayerShell => Ok(Box::new(layer_shell::LayerShellInputCapture::new()?)),
        #[cfg(x11)]
        Backend::X11 => Ok(Box::new(x11::X11InputCapture::new().await?)),
        #[cfg(windows)]
        Backend::Windows => Ok(Box::new(windows::WindowsInputCapture::new())),
        #[cfg(target_os = "macos")]
        Backend::MacOs => Ok(Box::new(macos::MacOSInputCapture::new().await?)),
        Backend::Dummy => Ok(Box::new(dummy::DummyInputCapture::new())),
    }
}

async fn create(
    backend: Option<Backend>,
    window_identifier: Arc<Mutex<Option<WindowIdentifier>>>,
) -> Result<
    Box<dyn Capture<Item = Result<(Position, CaptureEvent), CaptureError>>>,
    CaptureCreationError,
> {
    #[cfg(x11)]
    let backend = backend.or_else(|| input_event::native_x11_session().then_some(Backend::X11));
    if let Some(backend) = backend {
        let b = create_backend(backend, window_identifier).await;
        if b.is_ok() {
            log::info!("using capture backend: {backend}");
        }
        return b;
    }

    for backend in [
        #[cfg(libei)]
        Backend::InputCapturePortal,
        #[cfg(layer_shell)]
        Backend::LayerShell,
        #[cfg(x11)]
        Backend::X11,
        #[cfg(windows)]
        Backend::Windows,
        #[cfg(target_os = "macos")]
        Backend::MacOs,
    ] {
        match create_backend(backend, window_identifier.clone()).await {
            Ok(b) => {
                log::info!("using capture backend: {backend}");
                return Ok(b);
            }
            Err(e) if e.cancelled_by_user() => return Err(e),
            Err(e) => log::warn!("{backend} input capture backend unavailable: {e}"),
        }
    }
    Err(CaptureCreationError::NoAvailableBackend)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet, VecDeque},
        pin::Pin,
        task::{Context, Poll},
    };

    use async_trait::async_trait;
    use futures::task::noop_waker_ref;
    use futures_core::Stream;

    use super::{Capture, CaptureError, CaptureEvent, InputCapture, Position, route_handles};

    #[derive(Default)]
    struct QueuedCapture {
        events: VecDeque<(Position, CaptureEvent, bool)>,
        last_event_requires_enter_only: bool,
        passthrough: std::sync::Arc<std::sync::Mutex<Vec<(Position, bool)>>>,
        fail_release: bool,
        fail_destroy: bool,
        fail_enter_only: bool,
    }

    impl Stream for QueuedCapture {
        type Item = Result<(Position, CaptureEvent), CaptureError>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.events.pop_front() {
                Some((pos, event, requires_enter_only)) => {
                    self.last_event_requires_enter_only = requires_enter_only;
                    Poll::Ready(Some(Ok((pos, event))))
                }
                None => Poll::Pending,
            }
        }
    }

    #[async_trait]
    impl Capture for QueuedCapture {
        async fn create(&mut self, _pos: Position) -> Result<(), CaptureError> {
            Ok(())
        }

        async fn destroy(&mut self, _pos: Position) -> Result<(), CaptureError> {
            if self.fail_destroy {
                return Err(std::io::Error::other("simulated destroy failure").into());
            }
            Ok(())
        }

        async fn set_enter_only(
            &mut self,
            _pos: Position,
            _enabled: bool,
        ) -> Result<(), CaptureError> {
            if self.fail_enter_only {
                return Err(std::io::Error::other("simulated enter-only teardown failure").into());
            }
            Ok(())
        }

        fn last_event_requires_enter_only(&self) -> bool {
            self.last_event_requires_enter_only
        }

        fn set_passthrough(&mut self, pos: Position, enabled: bool) {
            self.passthrough.lock().unwrap().push((pos, enabled));
        }

        async fn release(&mut self) -> Result<(), CaptureError> {
            if self.fail_release {
                return Err(std::io::Error::other("simulated release failure").into());
            }
            Ok(())
        }

        async fn release_to(&mut self, _t: f64) -> Result<(), CaptureError> {
            self.release().await
        }

        async fn terminate(&mut self) -> Result<(), CaptureError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn destroy_discards_only_deleted_handles_cached_fanout() {
        let backend = QueuedCapture {
            events: VecDeque::from([(Position::Left, CaptureEvent::Begin(0.25), false)]),
            ..Default::default()
        };
        let mut capture = InputCapture {
            capture: Box::new(backend),
            enter_only_handles: HashSet::from([2, 3]),
            enter_only_positions: HashMap::from([(Position::Left, 2)]),
            id_map: HashMap::from([
                (1, Position::Left),
                (2, Position::Left),
                (3, Position::Left),
            ]),
            position_map: HashMap::from([(Position::Left, vec![1, 2, 3])]),
            pressed_keys: Default::default(),
            pending: Default::default(),
        };
        let mut context = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            Pin::new(&mut capture).poll_next(&mut context),
            Poll::Ready(Some(Ok((1, CaptureEvent::Begin(0.25)))))
        ));
        capture.destroy(2).await.unwrap();
        assert!(matches!(
            Pin::new(&mut capture).poll_next(&mut context),
            Poll::Ready(Some(Ok((3, CaptureEvent::Begin(0.25)))))
        ));
        assert!(Pin::new(&mut capture).poll_next(&mut context).is_pending());
    }

    #[tokio::test]
    async fn destroy_failure_keeps_deleted_handle_unroutable_and_other_events_ordered() {
        for enter_only_error in [false, true] {
            let backend = QueuedCapture {
                events: VecDeque::from([
                    (Position::Left, CaptureEvent::Begin(0.25), false),
                    (Position::Right, CaptureEvent::Begin(0.75), false),
                ]),
                fail_destroy: !enter_only_error,
                fail_enter_only: enter_only_error,
                ..Default::default()
            };
            let mut capture = InputCapture {
                capture: Box::new(backend),
                enter_only_handles: HashSet::from([7]),
                enter_only_positions: HashMap::from([(Position::Left, 1)]),
                id_map: HashMap::from([(7, Position::Left), (9, Position::Right)]),
                position_map: HashMap::from([
                    (Position::Left, vec![7]),
                    (Position::Right, vec![9]),
                ]),
                pressed_keys: Default::default(),
                pending: VecDeque::from([
                    (7, CaptureEvent::Begin(0.1)),
                    (9, CaptureEvent::Begin(0.2)),
                ]),
            };
            assert!(capture.destroy(7).await.is_err());
            assert!(!capture.id_map.contains_key(&7));
            assert!(!capture.position_map.contains_key(&Position::Left));
            assert!(!capture.enter_only_handles.contains(&7));
            assert!(!capture.enter_only_positions.contains_key(&Position::Left));
            let mut context = Context::from_waker(noop_waker_ref());
            assert!(matches!(
                Pin::new(&mut capture).poll_next(&mut context),
                Poll::Ready(Some(Ok((9, CaptureEvent::Begin(0.2)))))
            ));
            assert!(matches!(
                Pin::new(&mut capture).poll_next(&mut context),
                Poll::Ready(Some(Ok((9, CaptureEvent::Begin(0.75)))))
            ));
            assert!(Pin::new(&mut capture).poll_next(&mut context).is_pending());
        }
    }

    #[tokio::test]
    async fn release_discards_cached_fanout_and_retains_tracking_on_failure() {
        use input_event::{Event, KeyboardEvent, scancode::Linux};
        for fail_release in [false, true] {
            for with_position in [false, true] {
                let backend = QueuedCapture {
                    fail_release,
                    ..Default::default()
                };
                let mut capture = InputCapture {
                    capture: Box::new(backend),
                    enter_only_handles: Default::default(),
                    enter_only_positions: Default::default(),
                    id_map: Default::default(),
                    position_map: Default::default(),
                    pressed_keys: HashSet::from([Linux::KeyLeftCtrl]),
                    pending: VecDeque::from([(
                        7,
                        CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                            time: 0,
                            key: 29,
                            state: 1,
                        })),
                    )]),
                };
                let result = if with_position {
                    capture.release_to(0.75).await
                } else {
                    capture.release().await
                };
                assert_eq!(result.is_err(), fail_release);
                assert!(capture.pending.is_empty());
                assert_eq!(capture.keys_pressed(&[Linux::KeyLeftCtrl]), fail_release);
                assert!(
                    Pin::new(&mut capture)
                        .poll_next(&mut Context::from_waker(noop_waker_ref()))
                        .is_pending()
                );
            }
        }
    }

    #[test]
    fn unroutable_burst_yields_and_self_wakes_before_draining_the_backend() {
        use futures::task::{ArcWake, waker};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        #[derive(Default)]
        struct WakeCount(AtomicUsize);
        impl ArcWake for WakeCount {
            fn wake_by_ref(this: &Arc<Self>) {
                this.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        for filtered in [false, true] {
            let mut events = VecDeque::from(vec![
                (
                    if filtered {
                        Position::Left
                    } else {
                        Position::Right
                    },
                    CaptureEvent::Begin(0.25),
                    filtered
                );
                256
            ]);
            events.push_back((Position::Left, CaptureEvent::Begin(0.5), false));
            events.push_back((Position::Left, CaptureEvent::Begin(0.75), false));
            let backend = QueuedCapture {
                events,
                ..Default::default()
            };
            let mut capture = InputCapture {
                capture: Box::new(backend),
                enter_only_handles: Default::default(),
                enter_only_positions: Default::default(),
                id_map: HashMap::from([(7, Position::Left)]),
                position_map: HashMap::from([(Position::Left, vec![7])]),
                pressed_keys: Default::default(),
                pending: Default::default(),
            };
            let count = Arc::new(WakeCount::default());
            let wake = waker(count.clone());
            let mut context = Context::from_waker(&wake);
            for batch in 0..8 {
                assert!(
                    Pin::new(&mut capture).poll_next(&mut context).is_pending(),
                    "unroutable work must yield every 32 frames"
                );
                assert_eq!(count.0.load(Ordering::Relaxed), batch + 1);
            }
            assert!(matches!(
                Pin::new(&mut capture).poll_next(&mut context),
                Poll::Ready(Some(Ok((7, CaptureEvent::Begin(0.5)))))
            ));
            assert!(matches!(
                Pin::new(&mut capture).poll_next(&mut context),
                Poll::Ready(Some(Ok((7, CaptureEvent::Begin(0.75)))))
            ));
            assert!(Pin::new(&mut capture).poll_next(&mut context).is_pending());
            assert_eq!(
                count.0.load(Ordering::Relaxed),
                8,
                "idle must not keep waking itself"
            );
        }
    }

    #[tokio::test]
    async fn ready_control_can_run_before_an_unroutable_burst_is_drained() {
        use futures::StreamExt;
        let mut events = VecDeque::from(vec![
            (Position::Right, CaptureEvent::Begin(0.25), false);
            256
        ]);
        events.push_back((Position::Left, CaptureEvent::Begin(0.5), false));
        let backend = QueuedCapture {
            events,
            ..Default::default()
        };
        let mut capture = InputCapture {
            capture: Box::new(backend),
            enter_only_handles: Default::default(),
            enter_only_positions: Default::default(),
            id_map: HashMap::from([(7, Position::Left)]),
            position_map: HashMap::from([(Position::Left, vec![7])]),
            pressed_keys: Default::default(),
            pending: Default::default(),
        };
        let (send, control) = tokio::sync::oneshot::channel();
        send.send(()).unwrap();
        tokio::select! {
            biased;
            _ = capture.next() => panic!("ready control must run before draining the native burst"),
            result = control => result.unwrap(),
        }
        // Canceling the losing next() future must not lose later valid input.
        assert!(matches!(
            capture.next().await.unwrap().unwrap(),
            (7, CaptureEvent::Begin(0.5))
        ));
    }

    #[test]
    fn cooperative_routing_keeps_pressed_key_tracking_across_yields() {
        use input_event::{Event, KeyboardEvent, scancode::Linux};
        let key = |state| {
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                time: 0,
                key: Linux::KeyLeftCtrl as u32,
                state,
            }))
        };
        let mut events = VecDeque::from(vec![(Position::Right, key(1), false); 32]);
        events.push_back((Position::Right, key(0), false));
        events.push_back((Position::Left, CaptureEvent::Begin(0.5), false));
        let backend = QueuedCapture {
            events,
            ..Default::default()
        };
        let mut capture = InputCapture {
            capture: Box::new(backend),
            enter_only_handles: Default::default(),
            enter_only_positions: Default::default(),
            id_map: HashMap::from([(7, Position::Left)]),
            position_map: HashMap::from([(Position::Left, vec![7])]),
            pressed_keys: Default::default(),
            pending: Default::default(),
        };
        let mut context = Context::from_waker(noop_waker_ref());
        assert!(Pin::new(&mut capture).poll_next(&mut context).is_pending());
        assert!(capture.keys_pressed(&[Linux::KeyLeftCtrl]));
        assert!(matches!(
            Pin::new(&mut capture).poll_next(&mut context),
            Poll::Ready(Some(Ok((7, CaptureEvent::Begin(0.5)))))
        ));
        assert!(!capture.keys_pressed(&[Linux::KeyLeftCtrl]));
    }

    #[test]
    fn emulated_begin_is_routed_only_to_enter_only_handles() {
        let enter_only = HashSet::from([2]);
        assert_eq!(
            route_handles(&[1, 2], &enter_only, &CaptureEvent::Begin(0.5), true),
            vec![2]
        );
    }

    #[test]
    fn physical_begin_is_routed_to_all_handles() {
        let enter_only = HashSet::from([2]);
        assert_eq!(
            route_handles(&[1, 2], &enter_only, &CaptureEvent::Begin(0.5), false),
            vec![1, 2]
        );
    }

    fn empty_capture() -> InputCapture {
        InputCapture {
            capture: Box::new(QueuedCapture::default()),
            enter_only_handles: HashSet::new(),
            enter_only_positions: HashMap::new(),
            pressed_keys: HashSet::new(),
            id_map: HashMap::new(),
            pending: VecDeque::new(),
            position_map: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn offline_then_deactivate_or_delete_is_safe() {
        let mut capture = empty_capture();
        capture.create(7, Position::Right).await.unwrap();
        capture.pending.push_back((7, CaptureEvent::Begin(0.5)));
        capture.destroy(7).await.unwrap(); // connection failed
        capture.destroy(7).await.unwrap(); // disable or delete after failure
        capture.destroy(999).await.unwrap(); // late notification for removed peer
        assert!(capture.pending.is_empty());
        assert!(capture.id_map.is_empty());
        assert!(capture.position_map.is_empty());
        capture.create(7, Position::Left).await.unwrap(); // reconnect/reuse
        assert_eq!(capture.id_map[&7], Position::Left);
    }

    #[tokio::test]
    async fn repeated_create_and_incoming_cleanup_preserve_other_handles() {
        let mut capture = empty_capture();
        capture.create(7, Position::Right).await.unwrap();
        capture.create(7, Position::Right).await.unwrap();
        capture.create_enter_only(8, Position::Right).await.unwrap();
        capture.destroy(8).await.unwrap();
        capture.destroy(8).await.unwrap();
        assert_eq!(capture.position_map[&Position::Right], vec![7]);
        assert!(capture.enter_only_handles.is_empty());
        assert!(capture.enter_only_positions.is_empty());
        capture.create(7, Position::Left).await.unwrap();
        assert!(!capture.position_map.contains_key(&Position::Right));
        assert_eq!(capture.position_map[&Position::Left], vec![7]);
    }

    #[tokio::test]
    async fn passive_return_edge_does_not_disable_bidirectional_capture() {
        let updates = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut capture = empty_capture();
        capture.capture = Box::new(QueuedCapture {
            passthrough: updates.clone(),
            ..Default::default()
        });
        capture.create_enter_only(1, Position::Left).await.unwrap();
        capture.create(2, Position::Left).await.unwrap();
        capture.destroy(2).await.unwrap();
        capture.destroy(1).await.unwrap();
        assert_eq!(
            *updates.lock().unwrap(),
            vec![
                (Position::Left, true),
                (Position::Left, false),
                (Position::Left, true),
                (Position::Left, false),
            ]
        );
        updates.lock().unwrap().clear();
        capture.create(2, Position::Left).await.unwrap();
        capture.create_enter_only(1, Position::Left).await.unwrap();
        capture.destroy(1).await.unwrap();
        assert!(updates.lock().unwrap().iter().all(|(_, passive)| !passive));
    }

    #[test]
    fn unroutable_event_does_not_stall_the_next_ready_event() {
        let backend = QueuedCapture {
            events: VecDeque::from([
                (Position::Left, CaptureEvent::Begin(0.5), true),
                (Position::Left, CaptureEvent::Begin(0.5), false),
            ]),
            ..Default::default()
        };
        let mut capture = InputCapture {
            capture: Box::new(backend),
            enter_only_handles: HashSet::new(),
            enter_only_positions: HashMap::new(),
            pressed_keys: HashSet::new(),
            id_map: HashMap::from([(7, Position::Left)]),
            pending: VecDeque::new(),
            position_map: HashMap::from([(Position::Left, vec![7])]),
        };
        let mut context = Context::from_waker(noop_waker_ref());

        match Pin::new(&mut capture).poll_next(&mut context) {
            Poll::Ready(Some(Ok((7, CaptureEvent::Begin(0.5))))) => {}
            other => panic!("unexpected poll result: {other:?}"),
        }
    }
}
