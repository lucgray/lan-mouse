use async_trait::async_trait;
use futures_core::Stream;
use std::{
    collections::{HashSet, VecDeque},
    env,
    fmt::{self, Display},
    io::{self, ErrorKind},
    os::fd::{AsFd, RawFd},
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::unix::AsyncFd;
use wayland_protocols_wlr::data_control::v1::client::{
    zwlr_data_control_device_v1::{self, ZwlrDataControlDeviceV1},
    zwlr_data_control_manager_v1::ZwlrDataControlManagerV1,
    zwlr_data_control_offer_v1::ZwlrDataControlOfferV1,
};

use std::{
    fs::File,
    io::{BufWriter, Write},
    os::unix::prelude::AsRawFd,
    sync::Arc,
};

use wayland_protocols::{
    wp::{
        keyboard_shortcuts_inhibit::zv1::client::{
            zwp_keyboard_shortcuts_inhibit_manager_v1::ZwpKeyboardShortcutsInhibitManagerV1,
            zwp_keyboard_shortcuts_inhibitor_v1::ZwpKeyboardShortcutsInhibitorV1,
        },
        pointer_constraints::zv1::client::{
            zwp_locked_pointer_v1::ZwpLockedPointerV1,
            zwp_pointer_constraints_v1::{Lifetime, ZwpPointerConstraintsV1},
        },
        relative_pointer::zv1::client::{
            zwp_relative_pointer_manager_v1::ZwpRelativePointerManagerV1,
            zwp_relative_pointer_v1::{self, ZwpRelativePointerV1},
        },
    },
    xdg::xdg_output::zv1::client::{
        zxdg_output_manager_v1::ZxdgOutputManagerV1,
        zxdg_output_v1::{self, ZxdgOutputV1},
    },
};

use wayland_protocols_wlr::layer_shell::v1::client::{
    zwlr_layer_shell_v1::{Layer, ZwlrLayerShellV1},
    zwlr_layer_surface_v1::{self, Anchor, KeyboardInteractivity, ZwlrLayerSurfaceV1},
};

use wayland_client::{
    Connection, Dispatch, DispatchError, EventQueue, QueueHandle, WEnum,
    backend::{ReadEventsGuard, WaylandError},
    delegate_noop,
    globals::{Global, GlobalList, GlobalListContents, registry_queue_init},
    protocol::{
        wl_buffer, wl_compositor,
        wl_keyboard::{self, WlKeyboard},
        wl_output::{self, WlOutput},
        wl_pointer::{self, WlPointer},
        wl_region,
        wl_registry::{self, WlRegistry},
        wl_seat, wl_shm, wl_shm_pool,
        wl_surface::WlSurface,
    },
};

use input_event::{Event, KeyboardEvent, PointerEvent};

use crate::{CaptureError, CaptureEvent};

use super::{
    Capture, Position,
    error::{LayerShellCaptureCreationError, WaylandBindError},
};

struct Globals {
    compositor: wl_compositor::WlCompositor,
    pointer_constraints: ZwpPointerConstraintsV1,
    relative_pointer_manager: ZwpRelativePointerManagerV1,
    shortcut_inhibit_manager: Option<ZwpKeyboardShortcutsInhibitManagerV1>,
    seat: wl_seat::WlSeat,
    shm: wl_shm::WlShm,
    layer_shell: ZwlrLayerShellV1,
    xdg_output_manager: ZxdgOutputManagerV1,
}

#[derive(Clone, Debug)]
struct Output {
    wl_output: WlOutput,
    xdg_output: ZxdgOutputV1,
    global: Global,
    info: Option<OutputInfo>,
    pending_info: OutputInfo,
    has_xdg_info: bool,
}

impl Display for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(info) = &self.info {
            write!(
                f,
                "{} {}x{} @pos {:?} ({})",
                info.name, info.size.0, info.size.1, info.position, info.description
            )
        } else {
            write!(f, "unknown output")
        }
    }
}

#[derive(Clone, Debug, Default)]
struct OutputInfo {
    description: String,
    name: String,
    position: (i32, i32),
    size: (i32, i32),
}

const MAX_LAYER_SHELL_EVENTS: usize = 256;

#[derive(Default)]
struct PendingCaptureEvents {
    events: VecDeque<(Position, CaptureEvent)>,
    failed: bool,
    pending_failure: Option<CaptureError>,
}

impl PendingCaptureEvents {
    fn push_back(&mut self, event: (Position, CaptureEvent)) -> bool {
        if self.failed {
            return false;
        }
        if self.events.len() == MAX_LAYER_SHELL_EVENTS {
            return self.fail(CaptureError::LayerShellQueueOverloaded);
        }
        self.events.push_back(event);
        false
    }

    fn fail(&mut self, error: CaptureError) -> bool {
        if self.failed {
            return false;
        }
        self.failed = true;
        self.pending_failure = Some(error);
        self.events.clear();
        true
    }

    fn pop_front(&mut self) -> Option<Result<(Position, CaptureEvent), CaptureError>> {
        if let Some(error) = self.pending_failure.take() {
            return Some(Err(error));
        }
        self.events.pop_front().map(Ok)
    }
}

struct State {
    _clipboard_device: Option<ZwlrDataControlDeviceV1>,
    active_positions: HashSet<Position>,
    passthrough_positions: HashSet<Position>,
    return_edge: ReturnEdge,
    pointer: Option<WlPointer>,
    keyboard: Option<WlKeyboard>,
    pointer_lock: Option<ZwpLockedPointerV1>,
    rel_pointer: Option<ZwpRelativePointerV1>,
    shortcut_inhibitor: Option<ZwpKeyboardShortcutsInhibitorV1>,
    active_windows: Vec<Arc<Window>>,
    focused: Option<Arc<Window>>,
    global_list: GlobalList,
    globals: Globals,
    read_guard: Option<ReadEventsGuard>,
    qh: QueueHandle<Self>,
    pending_events: PendingCaptureEvents,
    outputs: Vec<Output>,
    scroll_discrete_pending: bool,
}

struct Inner {
    state: State,
    queue: EventQueue<State>,
}

#[derive(Default)]
struct ReturnEdge {
    focused: Option<(Position, f64)>,
    armed: bool,
}

impl ReturnEdge {
    fn arm(&mut self) {
        self.armed = true;
    }
    fn enter(&mut self, pos: Position, t: f64) -> Option<(Position, f64)> {
        self.focused = Some((pos, t));
        self.take()
    }
    fn take(&mut self) -> Option<(Position, f64)> {
        if !self.armed {
            return None;
        }
        let focused = self.focused?;
        self.armed = false;
        Some(focused)
    }
    fn motion(&mut self, dx: f64, dy: f64) -> Option<(Position, f64)> {
        let (pos, _) = self.focused?;
        let outward = match pos {
            Position::Left => dx < 0.,
            Position::Right => dx > 0.,
            Position::Top => dy < 0.,
            Position::Bottom => dy > 0.,
        };
        if outward { self.take() } else { None }
    }
}

impl AsRawFd for Inner {
    fn as_raw_fd(&self) -> RawFd {
        self.queue.as_fd().as_raw_fd()
    }
}

pub struct LayerShellInputCapture {
    inner: AsyncFd<Inner>,
    terminated: bool,
}

struct Window {
    buffer: wl_buffer::WlBuffer,
    surface: WlSurface,
    layer_surface: ZwlrLayerSurfaceV1,
    pos: Position,
    size: (i32, i32),
}

impl Window {
    fn new(
        state: &State,
        qh: &QueueHandle<State>,
        output: &WlOutput,
        pos: Position,
        size: (i32, i32),
    ) -> Window {
        log::debug!("creating window output: {output:?}, size: {size:?}");
        let g = &state.globals;

        let (width, height) = match pos {
            Position::Left | Position::Right => (1, size.1 as u32),
            Position::Top | Position::Bottom => (size.0 as u32, 1),
        };
        let mut file = tempfile::tempfile().unwrap();
        draw(&mut file, (width, height));
        let pool = g
            .shm
            .create_pool(file.as_fd(), (width * height * 4) as i32, qh, ());
        let buffer = pool.create_buffer(
            0,
            width as i32,
            height as i32,
            (width * 4) as i32,
            wl_shm::Format::Argb8888,
            qh,
            (),
        );
        let surface = g.compositor.create_surface(qh, ());

        let layer_surface = g.layer_shell.get_layer_surface(
            &surface,
            Some(output),
            Layer::Overlay,
            mouskip_brand::LAYER_SHELL_NAMESPACE.into(),
            qh,
            (),
        );
        let anchor = match pos {
            Position::Left => Anchor::Left,
            Position::Right => Anchor::Right,
            Position::Top => Anchor::Top,
            Position::Bottom => Anchor::Bottom,
        };

        layer_surface.set_anchor(anchor);
        layer_surface.set_size(width, height);
        layer_surface.set_exclusive_zone(-1);
        layer_surface.set_margin(0, 0, 0, 0);
        surface.set_input_region(None);
        surface.commit();
        Window {
            pos,
            size,
            buffer,
            surface,
            layer_surface,
        }
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        log::debug!("destroying window!");
        self.layer_surface.destroy();
        self.surface.destroy();
        self.buffer.destroy();
    }
}

fn cross_axis_position(pos: Position, size: (i32, i32), x: f64, y: f64) -> f64 {
    let (coordinate, extent) = match pos {
        Position::Left | Position::Right => (y, size.1),
        Position::Top | Position::Bottom => (x, size.0),
    };
    if extent <= 0 || !coordinate.is_finite() {
        return 0.5;
    }
    (coordinate / f64::from(extent)).clamp(0.0, 1.0)
}

fn get_edges(outputs: &[Output], pos: Position) -> Vec<(Output, i32)> {
    outputs
        .iter()
        .filter_map(|output| {
            output.info.as_ref().map(|info| {
                (
                    output.clone(),
                    match pos {
                        Position::Left => info.position.0,
                        Position::Right => info.position.0 + info.size.0,
                        Position::Top => info.position.1,
                        Position::Bottom => info.position.1 + info.size.1,
                    },
                )
            })
        })
        .collect()
}

fn get_output_configuration(state: &State, pos: Position) -> Vec<Output> {
    // get all output edges corresponding to the position
    let edges = get_edges(&state.outputs, pos);
    let opposite_edges = get_edges(&state.outputs, pos.opposite());

    // remove those edges that are at the same position
    // as an opposite edge of a different output
    edges
        .iter()
        .filter(|(_, edge)| !opposite_edges.iter().map(|(_, e)| *e).any(|e| &e == edge))
        .map(|(o, _)| o.clone())
        .collect()
}

fn draw(f: &mut File, (width, height): (u32, u32)) {
    let mut buf = BufWriter::new(f);
    for _ in 0..height {
        for _ in 0..width {
            if env::var("LM_DEBUG_LAYER_SHELL").ok().is_some() {
                // AARRGGBB
                buf.write_all(&0xff11d116u32.to_ne_bytes()).unwrap();
            } else {
                // AARRGGBB
                buf.write_all(&0x00000000u32.to_ne_bytes()).unwrap();
            }
        }
    }
}

impl LayerShellInputCapture {
    pub fn new() -> std::result::Result<Self, LayerShellCaptureCreationError> {
        let conn = Connection::connect_to_env()?;
        let (global_list, mut queue) = registry_queue_init::<State>(&conn)?;

        let qh = queue.handle();

        let compositor: wl_compositor::WlCompositor = global_list
            .bind(&qh, 4..=5, ())
            .map_err(|e| WaylandBindError::new(e, "wl_compositor 4..=5"))?;
        let xdg_output_manager: ZxdgOutputManagerV1 = global_list
            .bind(&qh, 1..=3, ())
            .map_err(|e| WaylandBindError::new(e, "xdg_output_manager 1..=3"))?;
        let shm: wl_shm::WlShm = global_list
            .bind(&qh, 1..=1, ())
            .map_err(|e| WaylandBindError::new(e, "wl_shm"))?;
        let layer_shell: ZwlrLayerShellV1 = global_list
            .bind(&qh, 3..=4, ())
            .map_err(|e| WaylandBindError::new(e, "wlr_layer_shell 3..=4"))?;
        let seat: wl_seat::WlSeat = global_list
            .bind(&qh, 7..=8, ())
            .map_err(|e| WaylandBindError::new(e, "wl_seat 7..=8"))?;

        let pointer_constraints: ZwpPointerConstraintsV1 = global_list
            .bind(&qh, 1..=1, ())
            .map_err(|e| WaylandBindError::new(e, "zwp_pointer_constraints_v1"))?;
        let relative_pointer_manager: ZwpRelativePointerManagerV1 = global_list
            .bind(&qh, 1..=1, ())
            .map_err(|e| WaylandBindError::new(e, "zwp_relative_pointer_manager_v1"))?;
        let shortcut_inhibit_manager: Result<
            ZwpKeyboardShortcutsInhibitManagerV1,
            WaylandBindError,
        > = global_list
            .bind(&qh, 1..=1, ())
            .map_err(|e| WaylandBindError::new(e, "zwp_keyboard_shortcuts_inhibit_manager_v1"));
        // layer-shell backend still works without this protocol so we make it an optional dependency
        if let Err(e) = &shortcut_inhibit_manager {
            log::warn!(
                "Shortcut inhibition unavailable: {e}. Compositor shortcuts may stay local. \
                 On Wayfire, add shortcuts-inhibit to [core] plugins and restart Wayfire."
            );
        }
        let shortcut_inhibit_manager = shortcut_inhibit_manager.ok();

        let clipboard_device =
            match global_list.bind::<ZwlrDataControlManagerV1, _, _>(&qh, 1..=2, ()) {
                Ok(manager) => Some(manager.get_data_device(&seat, &qh, ())),
                Err(error) => {
                    log::warn!("native clipboard change notifications unavailable: {error}");
                    None
                }
            };
        let mut state = State {
            _clipboard_device: clipboard_device,
            active_positions: Default::default(),
            passthrough_positions: Default::default(),
            return_edge: Default::default(),
            pointer: None,
            keyboard: None,
            global_list,
            globals: Globals {
                compositor,
                shm,
                layer_shell,
                seat,
                pointer_constraints,
                relative_pointer_manager,
                shortcut_inhibit_manager,
                xdg_output_manager,
            },
            pointer_lock: None,
            rel_pointer: None,
            shortcut_inhibitor: None,
            active_windows: Vec::new(),
            focused: None,
            qh,
            read_guard: None,
            pending_events: PendingCaptureEvents::default(),
            outputs: vec![],
            scroll_discrete_pending: false,
        };

        for global in state.global_list.contents().clone_list() {
            state.register_global(global);
        }

        // flush outgoing events
        queue.flush()?;

        let read_guard = loop {
            match queue.prepare_read() {
                Some(r) => break r,
                None => {
                    queue.dispatch_pending(&mut state)?;
                    continue;
                }
            }
        };
        state.read_guard = Some(read_guard);

        let inner = AsyncFd::new(Inner { queue, state })?;

        Ok(LayerShellInputCapture {
            inner,
            terminated: false,
        })
    }

    fn add_client(&mut self, pos: Position) {
        self.inner.get_mut().state.add_client(pos);
    }

    fn delete_client(&mut self, pos: Position) {
        let inner = self.inner.get_mut();
        inner.state.active_positions.remove(&pos);
        inner.state.passthrough_positions.remove(&pos);
        inner.state.retire_windows(Some(pos));
    }
}

impl State {
    fn queue_capture_event(&mut self, event: (Position, CaptureEvent)) {
        if self.pending_events.push_back(event) {
            self.ungrab();
        }
    }

    fn update_output_info(&mut self, name: u32) {
        let Some(output) = self.outputs.iter_mut().find(|o| o.global.name == name) else {
            log::debug!("ignoring info update for removed output {name}");
            return;
        };
        if output.has_xdg_info {
            output.info.replace(output.pending_info.clone());
            self.update_windows();
        }
    }

    fn register_global(&mut self, global: Global) {
        if global.interface.as_str() == "wl_output" {
            log::debug!("new output global: wl_output {}", global.name);
            let wl_output = self.global_list.registry().bind::<WlOutput, _, _>(
                global.name,
                4,
                &self.qh,
                global.name,
            );
            let xdg_output =
                self.globals
                    .xdg_output_manager
                    .get_xdg_output(&wl_output, &self.qh, global.name);
            self.outputs.push(Output {
                wl_output,
                xdg_output,
                global,
                info: None,
                has_xdg_info: false,
                pending_info: Default::default(),
            })
        }
    }

    fn deregister_global(&mut self, name: u32) {
        self.outputs.retain(|o| {
            if o.global.name == name {
                log::debug!("{o} (global {:?}) removed", o.global);
                o.xdg_output.destroy();
                o.wl_output.release();
                false
            } else {
                true
            }
        });
    }

    fn grab(
        &mut self,
        surface: &WlSurface,
        pointer: &WlPointer,
        serial: u32,
        qh: &QueueHandle<State>,
    ) {
        if self.pending_events.failed {
            return;
        }
        let window = self.focused.as_ref().unwrap();

        // hide the cursor
        pointer.set_cursor(serial, None, 0, 0);

        // capture input
        window
            .layer_surface
            .set_keyboard_interactivity(KeyboardInteractivity::Exclusive);
        window.surface.commit();

        // lock pointer
        if self.pointer_lock.is_none() {
            self.pointer_lock = Some(self.globals.pointer_constraints.lock_pointer(
                surface,
                pointer,
                None,
                Lifetime::Persistent,
                qh,
                (),
            ));
        }

        // request relative input
        if self.rel_pointer.is_none() {
            self.rel_pointer = Some(self.globals.relative_pointer_manager.get_relative_pointer(
                pointer,
                qh,
                (),
            ));
        }

        // capture modifier keys
        if let Some(shortcut_inhibit_manager) = &self.globals.shortcut_inhibit_manager {
            if self.shortcut_inhibitor.is_none() {
                self.shortcut_inhibitor = Some(shortcut_inhibit_manager.inhibit_shortcuts(
                    surface,
                    &self.globals.seat,
                    qh,
                    (),
                ));
            }
        }
    }

    fn observe_return_motion(&mut self, pointer: &WlPointer) {
        if self.rel_pointer.is_none() {
            self.rel_pointer = Some(self.globals.relative_pointer_manager.get_relative_pointer(
                pointer,
                &self.qh,
                (),
            ));
        }
    }

    fn notify_return(&mut self, pos: Position, t: f64) {
        input_event::diagnostics::control(
            input_event::diagnostics::Stage::Native,
            pos,
            input_event::diagnostics::Control::Edge,
            t,
        );
        self.queue_capture_event((pos, CaptureEvent::Begin(t)));
    }

    fn ungrab(&mut self) {
        self.return_edge.focused = None;
        self.scroll_discrete_pending = false;
        release_layer_capture(
            self.focused.take(),
            &mut self.pointer_lock,
            &mut self.rel_pointer,
            &mut self.shortcut_inhibitor,
        );
    }

    fn release_session(&mut self) {
        // A passive edge owns no grab. Retain its surface for a later remote
        // entry without wl_pointer.enter, but retire the old motion source.
        let passive = self.return_edge.focused.and_then(|_| self.focused.take());
        release_capture_session(
            &mut self.focused,
            &mut self.pending_events,
            &mut self.scroll_discrete_pending,
            |focused| {
                release_layer_capture(
                    focused,
                    &mut self.pointer_lock,
                    &mut self.rel_pointer,
                    &mut self.shortcut_inhibitor,
                );
            },
        );
        self.focused = passive;
    }

    fn retire_windows(&mut self, position: Option<Position>) {
        retire_capture_windows(
            &mut self.active_windows,
            &mut self.focused,
            &mut self.pending_events,
            position,
            |window| window.pos,
            |focus| {
                self.return_edge.focused = None;
                self.scroll_discrete_pending = false;
                release_layer_capture(
                    focus,
                    &mut self.pointer_lock,
                    &mut self.rel_pointer,
                    &mut self.shortcut_inhibitor,
                );
            },
        );
    }

    fn add_client(&mut self, pos: Position) {
        self.active_positions.insert(pos);
        let outputs = get_output_configuration(self, pos);

        log::info!(
            "adding capture for position {pos} - using outputs: {:?}",
            outputs
                .iter()
                .map(|o| o
                    .info
                    .as_ref()
                    .map(|i| i.name.to_owned())
                    .unwrap_or("unknown output".to_owned()))
                .collect::<Vec<_>>()
        );
        outputs.iter().for_each(|o| {
            if let Some(info) = o.info.as_ref() {
                let window = Window::new(self, &self.qh, &o.wl_output, pos, info.size);
                let window = Arc::new(window);
                self.active_windows.push(window);
            }
        });
    }

    fn update_windows(&mut self) {
        log::info!("active outputs: ");
        for output in self.outputs.iter().filter(|o| o.info.is_some()) {
            log::info!(" * {output}");
        }

        self.retire_windows(None);

        let active_positions = self.active_positions.iter().cloned().collect::<Vec<_>>();
        for pos in active_positions {
            self.add_client(pos);
        }
    }
}

fn release_capture_session<F>(
    focused: &mut Option<F>,
    pending: &mut PendingCaptureEvents,
    scroll_discrete_pending: &mut bool,
    release: impl FnOnce(Option<F>),
) {
    let focused = focused.take();
    pending.events.clear();
    *scroll_discrete_pending = false;
    // Keep the first recorded failure: explicit release must not hide a fault
    // or reset the sticky failed state before the stream reports it.
    release(focused);
}

fn release_layer_capture(
    focused: Option<Arc<Window>>,
    pointer_lock: &mut Option<ZwpLockedPointerV1>,
    rel_pointer: &mut Option<ZwpRelativePointerV1>,
    shortcut_inhibitor: &mut Option<ZwpKeyboardShortcutsInhibitorV1>,
) {
    ungrab_resources(
        focused,
        |window| {
            window
                .layer_surface
                .set_keyboard_interactivity(KeyboardInteractivity::None);
            window.surface.commit();
        },
        || {
            if let Some(pointer_lock) = pointer_lock.take() {
                pointer_lock.destroy();
            }
            if let Some(rel_pointer) = rel_pointer.take() {
                rel_pointer.destroy();
            }
            if let Some(shortcut_inhibitor) = shortcut_inhibitor.take() {
                shortcut_inhibitor.destroy();
            }
        },
    );
}

fn retire_capture_windows<W>(
    windows: &mut Vec<W>,
    focused: &mut Option<W>,
    pending: &mut PendingCaptureEvents,
    position: Option<Position>,
    window_position: impl Fn(&W) -> Position,
    release: impl FnOnce(Option<W>),
) {
    let removes = |window: &W| position.is_none_or(|pos| window_position(window) == pos);
    // Release while the surface still lives. Missing focus may leave orphaned
    // native capture resources; an unrelated live focus must remain untouched.
    if focused.as_ref().is_none_or(&removes) {
        release(focused.take());
    }
    windows.retain(|window| !removes(window));
    pending
        .events
        .retain(|(pos, _)| position.is_some_and(|removed| *pos != removed));
    // Removing windows does not recover a previously overloaded backend.
}

fn update_seat_devices<P, K>(
    pointer: &mut Option<P>,
    keyboard: &mut Option<K>,
    capabilities: wl_seat::Capability,
    create_pointer: impl FnOnce() -> P,
    create_keyboard: impl FnOnce() -> K,
    release_pointer: impl FnOnce(P),
    release_keyboard: impl FnOnce(K),
) {
    update_seat_device(
        pointer,
        capabilities.contains(wl_seat::Capability::Pointer),
        create_pointer,
        release_pointer,
    );
    update_seat_device(
        keyboard,
        capabilities.contains(wl_seat::Capability::Keyboard),
        create_keyboard,
        release_keyboard,
    );
}

fn update_seat_device<T>(
    device: &mut Option<T>,
    available: bool,
    create: impl FnOnce() -> T,
    release: impl FnOnce(T),
) {
    if available {
        if device.is_none() {
            *device = Some(create());
        }
    } else if let Some(device) = device.take() {
        release(device);
    }
}

fn queue_seat_capability_loss(
    pending: &mut PendingCaptureEvents,
    capabilities: wl_seat::Capability,
    has_pointer: bool,
    has_keyboard: bool,
    capturing: bool,
) -> bool {
    if !capturing && pending.events.is_empty() {
        return false;
    }
    let pointer_lost = has_pointer && !capabilities.contains(wl_seat::Capability::Pointer);
    let keyboard_lost = has_keyboard && !capabilities.contains(wl_seat::Capability::Keyboard);
    let lost = match (pointer_lost, keyboard_lost) {
        (true, true) => "pointer and keyboard",
        (true, false) => "pointer",
        (false, true) => "keyboard",
        (false, false) => return false,
    };
    pending.fail(CaptureError::LayerShellSeatCapabilityLost { lost })
}

fn capture_source_matches<I: PartialEq>(current: Option<&I>, source: &I) -> bool {
    current.is_some_and(|current| current == source)
}

fn take_focus_on_leave<S: PartialEq, F>(
    focused: &mut Option<F>,
    surface: &S,
    focus_surface: impl Fn(&F) -> &S,
) -> Option<F> {
    if capture_source_matches(focused.as_ref().map(focus_surface), surface) {
        focused.take()
    } else {
        None
    }
}

fn keyboard_capture_event(
    current: Option<&WlKeyboard>,
    source: &WlKeyboard,
    event: wl_keyboard::Event,
    position: Option<Position>,
) -> Option<(Position, CaptureEvent)> {
    if !capture_source_matches(current, source) {
        return None;
    }
    let event = match event {
        wl_keyboard::Event::Key {
            time, key, state, ..
        } => KeyboardEvent::Key {
            time,
            key,
            state: u32::from(state) as u8,
        },
        wl_keyboard::Event::Modifiers {
            mods_depressed,
            mods_latched,
            mods_locked,
            group,
            ..
        } => KeyboardEvent::Modifiers {
            depressed: mods_depressed,
            latched: mods_latched,
            locked: mods_locked,
            group,
        },
        _ => return None,
    };
    Some((position?, CaptureEvent::Input(Event::Keyboard(event))))
}

fn relative_motion_event(
    current: Option<&ZwpRelativePointerV1>,
    source: &ZwpRelativePointerV1,
    event: zwp_relative_pointer_v1::Event,
    position: Option<Position>,
) -> Option<(Position, CaptureEvent)> {
    if !capture_source_matches(current, source) {
        return None;
    }
    if let zwp_relative_pointer_v1::Event::RelativeMotion {
        utime_hi,
        utime_lo,
        dx_unaccel: dx,
        dy_unaccel: dy,
        ..
    } = event
    {
        let pos = position?;
        let time = ((((utime_hi as u64) << 32) | utime_lo as u64) / 1000) as u32;
        Some((
            pos,
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { time, dx, dy })),
        ))
    } else {
        None
    }
}

fn ungrab_resources<F>(
    focused: Option<F>,
    release_focus: impl FnOnce(&F),
    release_resources: impl FnOnce(),
) {
    // A retired focus can be the last surface owner. Keep it alive until all
    // capture objects referencing the surface have been destroyed.
    if let Some(focused) = focused.as_ref() {
        release_focus(focused);
    }
    release_resources();
}

fn terminate_capture(
    terminated: &mut bool,
    cleanup: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    // A previously failed stream still needs resource cleanup; do not skip it.
    *terminated = true;
    cleanup()
}

fn wayland_io_error(error: WaylandError) -> io::Error {
    match error {
        WaylandError::Io(error) => error,
        WaylandError::Protocol(error) => {
            io::Error::other(format!("Wayland protocol violation: {error}"))
        }
    }
}

fn read_wayland_result(result: Result<usize, WaylandError>) -> io::Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(WaylandError::Io(error)) if error.kind() == ErrorKind::WouldBlock => Ok(()),
        Err(error) => Err(wayland_io_error(error)),
    }
}

fn dispatch_wayland_result(result: Result<usize, DispatchError>) -> io::Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(DispatchError::Backend(error)) => Err(wayland_io_error(error)),
        Err(error) => Err(io::Error::other(format!("Wayland dispatch error: {error}"))),
    }
}

fn flush_wayland_result(result: Result<(), WaylandError>) -> io::Result<()> {
    result.map_err(wayland_io_error)
}

fn poll_capture_stream<T>(
    terminated: &mut bool,
    poll: impl FnOnce() -> Poll<Option<Result<T, CaptureError>>>,
) -> Poll<Option<Result<T, CaptureError>>> {
    if *terminated {
        return Poll::Ready(None);
    }
    let result = poll();
    if matches!(result, Poll::Ready(Some(Err(_))) | Poll::Ready(None)) {
        *terminated = true;
    }
    result
}

impl Inner {
    fn read(&mut self) -> io::Result<()> {
        let guard = self
            .state
            .read_guard
            .take()
            .ok_or_else(|| io::Error::other("Wayland read guard is missing"))?;
        read_wayland_result(guard.read())
    }

    fn prepare_read(&mut self) -> io::Result<()> {
        loop {
            if let Some(guard) = self.queue.prepare_read() {
                self.state.read_guard = Some(guard);
                break Ok(());
            } else {
                self.dispatch_events()?;
            }
        }
    }

    fn dispatch_events(&mut self) -> io::Result<()> {
        dispatch_wayland_result(self.queue.dispatch_pending(&mut self.state))
    }

    fn flush_events(&mut self) -> io::Result<()> {
        flush_wayland_result(self.queue.flush())
    }
}

#[async_trait]
impl Capture for LayerShellInputCapture {
    fn shortcut_inhibit_missing(&self) -> bool {
        self.inner
            .get_ref()
            .state
            .globals
            .shortcut_inhibit_manager
            .is_none()
    }

    async fn create(&mut self, pos: Position) -> Result<(), CaptureError> {
        self.add_client(pos);
        let inner = self.inner.get_mut();
        Ok(inner.flush_events()?)
    }

    async fn destroy(&mut self, pos: Position) -> Result<(), CaptureError> {
        self.delete_client(pos);
        let inner = self.inner.get_mut();
        Ok(inner.flush_events()?)
    }

    async fn set_enter_only(&mut self, _pos: Position, _enabled: bool) -> Result<(), CaptureError> {
        Ok(())
    }

    fn set_passthrough(&mut self, pos: Position, enabled: bool) {
        let state = &mut self.inner.get_mut().state;
        if enabled {
            state.passthrough_positions.insert(pos);
        } else {
            state.passthrough_positions.remove(&pos);
            if state.return_edge.focused.is_some_and(|(p, _)| p == pos) {
                state.ungrab();
            }
        }
    }

    fn remote_enter(&mut self) -> Result<(), CaptureError> {
        let inner = self.inner.get_mut();
        let state = &mut inner.state;
        state.return_edge.arm();
        if let Some((pos, _)) = state.return_edge.focused {
            log::info!("rearmed return edge while pointer remains at {pos}");
            if let Some(pointer) = state.pointer.clone() {
                state.observe_return_motion(&pointer);
            }
        }
        Ok(inner.flush_events()?)
    }

    async fn release(&mut self) -> Result<(), CaptureError> {
        log::debug!("releasing pointer");
        let inner = self.inner.get_mut();
        inner.state.release_session();
        Ok(inner.flush_events()?)
    }

    async fn release_to(&mut self, _t: f64) -> Result<(), CaptureError> {
        self.release().await
    }

    async fn terminate(&mut self) -> Result<(), CaptureError> {
        let inner = self.inner.get_mut();
        Ok(terminate_capture(&mut self.terminated, || {
            inner.state.return_edge = ReturnEdge::default();
            inner.state.release_session();
            update_seat_devices(
                &mut inner.state.pointer,
                &mut inner.state.keyboard,
                wl_seat::Capability::empty(),
                || unreachable!("no pointer capability"),
                || unreachable!("no keyboard capability"),
                |pointer| pointer.release(),
                |keyboard| keyboard.release(),
            );
            inner.state.active_windows.clear();
            inner.state.active_positions.clear();
            inner.state.passthrough_positions.clear();
            inner.state.pending_events.pending_failure = None;
            inner.state.read_guard.take();
            inner.flush_events()
        })?)
    }
}

impl Stream for LayerShellInputCapture {
    type Item = Result<(Position, CaptureEvent), CaptureError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        poll_capture_stream(&mut this.terminated, || {
            poll_wayland_capture(&mut this.inner, cx)
        })
    }
}

fn poll_wayland_capture(
    backend: &mut AsyncFd<Inner>,
    cx: &mut Context<'_>,
) -> Poll<Option<Result<(Position, CaptureEvent), CaptureError>>> {
    if let Some(event) = backend.get_mut().state.pending_events.pop_front() {
        return Poll::Ready(Some(event));
    }

    loop {
        let mut guard = ready!(backend.poll_read_ready_mut(cx))?;

        {
            let inner = guard.get_inner_mut();

            // read events
            inner.read()?;

            // dispatch the events
            inner.dispatch_events()?;

            // flush outgoing events
            if let Err(e) = inner.flush_events() {
                if e.kind() != ErrorKind::WouldBlock {
                    return Poll::Ready(Some(Err(e.into())));
                }
            }

            // prepare for the next read
            match inner.prepare_read() {
                Ok(_) => {}
                Err(e) => return Poll::Ready(Some(Err(e.into()))),
            }
        }

        // clear read readiness for tokio read guard
        // guard.clear_ready_matching(Ready::READABLE);
        guard.clear_ready();

        // if an event has been queued during dispatch_events() we return it
        match guard.get_inner_mut().state.pending_events.pop_front() {
            Some(event) => return Poll::Ready(Some(event)),
            None => continue,
        }
    }
}

impl Dispatch<wl_seat::WlSeat, ()> for State {
    fn event(
        state: &mut Self,
        seat: &wl_seat::WlSeat,
        event: <wl_seat::WlSeat as wayland_client::Proxy>::Event,
        _: &(),
        _: &Connection,
        qh: &QueueHandle<Self>,
    ) {
        if let wl_seat::Event::Capabilities {
            capabilities: WEnum::Value(capabilities),
        } = event
        {
            if queue_seat_capability_loss(
                &mut state.pending_events,
                capabilities,
                state.pointer.is_some(),
                state.keyboard.is_some(),
                state.focused.is_some(),
            ) {
                state.ungrab();
            }
            update_seat_devices(
                &mut state.pointer,
                &mut state.keyboard,
                capabilities,
                || seat.get_pointer(qh, ()),
                || seat.get_keyboard(qh, ()),
                |pointer| pointer.release(),
                |keyboard| keyboard.release(),
            );
        }
    }
}

impl Dispatch<WlPointer, ()> for State {
    fn event(
        app: &mut Self,
        pointer: &WlPointer,
        event: <WlPointer as wayland_client::Proxy>::Event,
        _: &(),
        _: &Connection,
        qh: &QueueHandle<Self>,
    ) {
        if app.pending_events.failed || !capture_source_matches(app.pointer.as_ref(), pointer) {
            return;
        }
        match event {
            wl_pointer::Event::Enter {
                serial,
                surface,
                surface_x,
                surface_y,
            } => {
                let Some(window) = app
                    .active_windows
                    .iter()
                    .find(|w| w.surface == surface)
                    .cloned()
                else {
                    return;
                };
                let pos = window.pos;
                let t = cross_axis_position(pos, window.size, surface_x, surface_y);
                if app.focused.is_some() {
                    app.ungrab();
                }
                app.focused = Some(window);
                // Incoming-only return edges notify the sender without hiding
                // or locking the local cursor. Otherwise release leaves an
                // invisible cursor on the one-pixel surface until it moves out.
                if app.passthrough_positions.contains(&pos) {
                    // Relative motion still arrives when the compositor clamps
                    // the cursor at the physical edge, without locking it.
                    app.observe_return_motion(pointer);
                    if let Some((pos, t)) = app.return_edge.enter(pos, t) {
                        app.notify_return(pos, t);
                    }
                } else {
                    app.grab(&surface, pointer, serial, qh);
                    app.notify_return(pos, t);
                }
            }
            wl_pointer::Event::Motion {
                surface_x,
                surface_y,
                ..
            } => {
                if let Some((pos, t)) = &mut app.return_edge.focused {
                    if let Some(window) = &app.focused {
                        *t = cross_axis_position(*pos, window.size, surface_x, surface_y);
                    }
                }
            }
            wl_pointer::Event::Leave { surface, .. } => {
                let focused = take_focus_on_leave(&mut app.focused, &surface, |w| &w.surface);
                if focused.is_none() {
                    return;
                }
                app.return_edge.focused = None;
                /* There are rare cases, where when a window is opened in
                 * just the wrong moment, the pointer is released, while
                 * still grabbed.
                 * In that case, the pointer must be ungrabbed, otherwise
                 * it is impossible to grab it again (since the pointer
                 * lock, relative pointer,... objects are still in place)
                 */
                if app.pointer_lock.is_some() {
                    log::warn!("compositor released mouse");
                }
                app.scroll_discrete_pending = false;
                release_layer_capture(
                    focused,
                    &mut app.pointer_lock,
                    &mut app.rel_pointer,
                    &mut app.shortcut_inhibitor,
                );
            }
            _ if app.return_edge.focused.is_some() => {}
            wl_pointer::Event::Button {
                serial: _,
                time,
                button,
                state,
            } => {
                let Some(pos) = app.focused.as_ref().map(|window| window.pos) else {
                    return;
                };
                app.queue_capture_event((
                    pos,
                    CaptureEvent::Input(Event::Pointer(PointerEvent::Button {
                        time,
                        button,
                        state: u32::from(state),
                    })),
                ));
            }
            wl_pointer::Event::Axis { time, axis, value } => {
                let Some(pos) = app.focused.as_ref().map(|window| window.pos) else {
                    return;
                };
                if app.scroll_discrete_pending {
                    // each axisvalue120 event is coupled with
                    // a corresponding axis event, which needs to
                    // be ignored to not duplicate the scrolling
                    app.scroll_discrete_pending = false;
                } else {
                    app.queue_capture_event((
                        pos,
                        CaptureEvent::Input(Event::Pointer(PointerEvent::Axis {
                            time,
                            axis: u32::from(axis) as u8,
                            value,
                        })),
                    ));
                }
            }
            wl_pointer::Event::AxisValue120 { axis, value120 } => {
                let Some(pos) = app.focused.as_ref().map(|window| window.pos) else {
                    return;
                };
                app.scroll_discrete_pending = true;
                app.queue_capture_event((
                    pos,
                    CaptureEvent::Input(Event::Pointer(PointerEvent::AxisDiscrete120 {
                        axis: u32::from(axis) as u8,
                        value: value120,
                    })),
                ));
            }
            wl_pointer::Event::Frame => {
                // TODO properly handle frame events
                // we simply insert a frame event on the client side
                // after each event for now
            }
            _ => {}
        }
    }
}

impl Dispatch<WlKeyboard, ()> for State {
    fn event(
        app: &mut Self,
        keyboard: &WlKeyboard,
        event: wl_keyboard::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if app.return_edge.focused.is_some() {
            return;
        }
        if let Some(event) = keyboard_capture_event(
            app.keyboard.as_ref(),
            keyboard,
            event,
            app.focused.as_ref().map(|window| window.pos),
        ) {
            app.queue_capture_event(event);
        }
    }
}

impl Dispatch<ZwpRelativePointerV1, ()> for State {
    fn event(
        app: &mut Self,
        source: &ZwpRelativePointerV1,
        event: <ZwpRelativePointerV1 as wayland_client::Proxy>::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let Some(event) = relative_motion_event(
            app.rel_pointer.as_ref(),
            source,
            event,
            app.focused.as_ref().map(|window| window.pos),
        ) {
            if app.return_edge.focused.is_some() {
                if let CaptureEvent::Input(Event::Pointer(PointerEvent::Motion {
                    dx, dy, ..
                })) = event.1
                {
                    if let Some((pos, t)) = app.return_edge.motion(dx, dy) {
                        app.notify_return(pos, t);
                    }
                }
                return;
            }
            app.queue_capture_event(event);
        }
    }
}

impl Dispatch<ZwlrLayerSurfaceV1, ()> for State {
    fn event(
        app: &mut Self,
        layer_surface: &ZwlrLayerSurfaceV1,
        event: <ZwlrLayerSurfaceV1 as wayland_client::Proxy>::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let zwlr_layer_surface_v1::Event::Configure { serial, .. } = event {
            if let Some(window) = app
                .active_windows
                .iter()
                .find(|w| &w.layer_surface == layer_surface)
            {
                // client corresponding to the layer_surface
                let surface = &window.surface;
                let buffer = &window.buffer;
                surface.attach(Some(buffer), 0, 0);
                layer_surface.ack_configure(serial);
                surface.commit();
            }
        }
    }
}

// delegate wl_registry events to App itself
impl Dispatch<WlRegistry, GlobalListContents> for State {
    fn event(
        state: &mut Self,
        _registry: &WlRegistry,
        event: <WlRegistry as wayland_client::Proxy>::Event,
        _data: &GlobalListContents,
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            wl_registry::Event::Global {
                name,
                interface,
                version,
            } => {
                state.register_global(Global {
                    name,
                    interface,
                    version,
                });
            }
            wl_registry::Event::GlobalRemove { name } => {
                state.deregister_global(name);
            }
            _ => {}
        }
    }
}

impl Dispatch<ZxdgOutputV1, u32> for State {
    fn event(
        state: &mut Self,
        _: &ZxdgOutputV1,
        event: <ZxdgOutputV1 as wayland_client::Proxy>::Event,
        name: &u32,
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        let Some(output) = state.outputs.iter_mut().find(|o| o.global.name == *name) else {
            log::debug!("ignoring xdg_output event for removed output {name}");
            return;
        };

        log::debug!("xdg_output {name} - {event:?}");
        match event {
            zxdg_output_v1::Event::LogicalPosition { x, y } => {
                output.pending_info.position = (x, y);
                output.has_xdg_info = true;
            }
            zxdg_output_v1::Event::LogicalSize { width, height } => {
                output.pending_info.size = (width, height);
                output.has_xdg_info = true;
            }
            zxdg_output_v1::Event::Done => {
                log::warn!("Use of deprecated xdg-output event \"done\"");
                state.update_output_info(*name);
            }
            zxdg_output_v1::Event::Name { name } => {
                output.pending_info.name = name;
                output.has_xdg_info = true;
            }
            zxdg_output_v1::Event::Description { description } => {
                output.pending_info.description = description;
                output.has_xdg_info = true;
            }
            _ => todo!(),
        }
    }
}

impl Dispatch<WlOutput, u32> for State {
    fn event(
        state: &mut Self,
        _wl_output: &WlOutput,
        event: <WlOutput as wayland_client::Proxy>::Event,
        name: &u32,
        _conn: &Connection,
        _qhandle: &QueueHandle<Self>,
    ) {
        log::debug!("wl_output {name} - {event:?}");
        if let wl_output::Event::Done = event {
            state.update_output_info(*name);
        }
    }
}

// don't emit any events
delegate_noop!(State: wl_region::WlRegion);
delegate_noop!(State: wl_shm_pool::WlShmPool);
delegate_noop!(State: wl_compositor::WlCompositor);
delegate_noop!(State: ZwlrLayerShellV1);
delegate_noop!(State: ZwpRelativePointerManagerV1);
delegate_noop!(State: ZwpKeyboardShortcutsInhibitManagerV1);
delegate_noop!(State: ZwpPointerConstraintsV1);

// ignore events
delegate_noop!(State: ignore ZxdgOutputManagerV1);
delegate_noop!(State: ignore wl_shm::WlShm);
delegate_noop!(State: ignore wl_buffer::WlBuffer);
delegate_noop!(State: ignore WlSurface);
delegate_noop!(State: ignore ZwpKeyboardShortcutsInhibitorV1);
delegate_noop!(State: ignore ZwpLockedPointerV1);

impl Dispatch<ZwlrDataControlDeviceV1, ()> for State {
    fn event(
        _: &mut Self,
        _: &ZwlrDataControlDeviceV1,
        event: zwlr_data_control_device_v1::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            zwlr_data_control_device_v1::Event::Selection { id: Some(offer) } => {
                input_event::clipboard_selection_changed();
                offer.destroy();
            }
            zwlr_data_control_device_v1::Event::PrimarySelection { id: Some(offer) } => {
                offer.destroy()
            }
            zwlr_data_control_device_v1::Event::Finished => {
                log::warn!("native clipboard change notifications stopped")
            }
            _ => {}
        }
    }
    wayland_client::event_created_child!(State,ZwlrDataControlDeviceV1,[0=>(ZwlrDataControlOfferV1,())]);
}
delegate_noop!(State:ignore ZwlrDataControlOfferV1);
delegate_noop!(State:ignore ZwlrDataControlManagerV1);

#[cfg(test)]
mod edge_position_tests {
    use super::*;

    #[test]
    fn return_edge_rearms_while_pointer_stays_on_surface() {
        let mut edge = ReturnEdge::default();
        edge.arm();
        assert_eq!(edge.enter(Position::Left, 0.4), Some((Position::Left, 0.4)));
        assert_eq!(edge.motion(-1., 0.), None);
        // A new remote session starts without another wl_pointer.enter.
        edge.arm();
        assert_eq!(edge.motion(1., 0.), None);
        assert_eq!(edge.motion(-1., 0.), Some((Position::Left, 0.4)));
        for _ in 0..100 {
            assert_eq!(edge.motion(-1., 0.), None);
        }
    }

    #[test]
    fn return_edge_requires_active_session_focus_and_outward_motion() {
        for (pos, dx, dy) in [
            (Position::Left, -1., 0.),
            (Position::Right, 1., 0.),
            (Position::Top, 0., -1.),
            (Position::Bottom, 0., 1.),
        ] {
            let mut edge = ReturnEdge::default();
            assert_eq!(edge.enter(pos, 0.5), None);
            assert_eq!(edge.motion(dx, dy), None);
            edge.arm();
            assert_eq!(edge.motion(-dx, -dy), None);
            assert_eq!(edge.motion(0., 0.), None);
            assert_eq!(edge.motion(dx, dy), Some((pos, 0.5)));
            edge.arm();
            edge.focused = None;
            assert_eq!(edge.motion(dx, dy), None);
        }
    }

    #[test]
    fn return_position_uses_logical_output_size_and_actual_crossing() {
        assert_eq!(
            cross_axis_position(Position::Left, (1600, 900), 0., 225.),
            0.25
        );
        assert_eq!(
            cross_axis_position(Position::Right, (1600, 900), 0., 675.),
            0.75
        );
        assert_eq!(
            cross_axis_position(Position::Top, (1600, 900), 1200., 0.),
            0.75
        );
        assert_eq!(
            cross_axis_position(Position::Bottom, (1600, 900), 400., 0.),
            0.25
        );
    }

    #[test]
    fn return_position_is_bounded() {
        assert_eq!(
            cross_axis_position(Position::Left, (1600, 900), 0., -1.),
            0.
        );
        assert_eq!(
            cross_axis_position(Position::Left, (1600, 900), 0., 901.),
            1.
        );
        assert_eq!(
            cross_axis_position(Position::Left, (1600, 900), 0., f64::NAN),
            0.5
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NativeProxyFixture {
        _connection: Connection,
        _peer: std::os::unix::net::UnixStream,
        surfaces: [WlSurface; 2],
        pointers: [WlPointer; 2],
        relative: [ZwpRelativePointerV1; 2],
        seat: wl_seat::WlSeat,
        qh: QueueHandle<ProxyFixtureState>,
    }

    struct ProxyFixtureState;
    delegate_noop!(ProxyFixtureState: ignore wl_registry::WlRegistry);
    delegate_noop!(ProxyFixtureState: wl_compositor::WlCompositor);
    delegate_noop!(ProxyFixtureState: ignore WlSurface);
    delegate_noop!(ProxyFixtureState: ignore wl_seat::WlSeat);
    delegate_noop!(ProxyFixtureState: ignore WlPointer);
    delegate_noop!(ProxyFixtureState: ignore WlKeyboard);
    delegate_noop!(ProxyFixtureState: ZwpRelativePointerManagerV1);
    delegate_noop!(ProxyFixtureState: ignore ZwpRelativePointerV1);

    impl NativeProxyFixture {
        fn new() -> Self {
            let (client, peer) = std::os::unix::net::UnixStream::pair().unwrap();
            let connection = Connection::from_socket(client).unwrap();
            let queue = connection.new_event_queue::<ProxyFixtureState>();
            let qh = queue.handle();
            let registry = connection.display().get_registry(&qh, ());
            // Allocate real client objects on a private socket, without a real
            // compositor. Requests are not flushed to the desktop.
            let compositor = registry.bind::<wl_compositor::WlCompositor, _, _>(1, 4, &qh, ());
            let seat = registry.bind::<wl_seat::WlSeat, _, _>(2, 8, &qh, ());
            let manager = registry.bind::<ZwpRelativePointerManagerV1, _, _>(3, 1, &qh, ());
            let pointers = [seat.get_pointer(&qh, ()), seat.get_pointer(&qh, ())];
            let relative = [
                manager.get_relative_pointer(&pointers[0], &qh, ()),
                manager.get_relative_pointer(&pointers[1], &qh, ()),
            ];
            let surfaces = [
                compositor.create_surface(&qh, ()),
                compositor.create_surface(&qh, ()),
            ];
            Self {
                _connection: connection,
                _peer: peer,
                surfaces,
                pointers,
                relative,
                seat,
                qh,
            }
        }

        fn acknowledge_deleted_id(&mut self, id: u32) {
            // A controlled wl_display.delete_id frame lets the real client
            // backend recycle an ID. This is not a compositor acceptance test.
            let mut frame = Vec::new();
            frame.extend_from_slice(&1u32.to_ne_bytes());
            frame.extend_from_slice(&((12u32 << 16) | 1).to_ne_bytes());
            frame.extend_from_slice(&id.to_ne_bytes());
            self._peer.write_all(&frame).unwrap();
            // An internal display event can be consumed without enqueuing a
            // dispatched event, so the read may end with WouldBlock afterward.
            read_wayland_result(self._connection.prepare_read().unwrap().read()).unwrap();
        }
    }

    fn native_motion() -> zwp_relative_pointer_v1::Event {
        zwp_relative_pointer_v1::Event::RelativeMotion {
            utime_hi: 1,
            utime_lo: 8000,
            dx: 40.0,
            dy: -20.0,
            dx_unaccel: 4.25,
            dy_unaccel: -2.5,
        }
    }

    #[test]
    fn stale_surface_leave_preserves_replacement_focus() {
        let fixture = NativeProxyFixture::new();
        let mut focus = Some((fixture.surfaces[1].clone(), Position::Right));
        let release = take_focus_on_leave(&mut focus, &fixture.surfaces[0], |focus| &focus.0);
        assert!(
            release.is_none(),
            "old surface released replacement capture"
        );
        assert_eq!(focus.as_ref().unwrap().1, Position::Right);
        assert_eq!(focus.as_ref().unwrap().0, fixture.surfaces[1]);
    }

    #[test]
    fn stale_relative_motion_is_not_routed_to_replacement_focus() {
        let fixture = NativeProxyFixture::new();
        let event = relative_motion_event(
            Some(&fixture.relative[1]),
            &fixture.relative[0],
            native_motion(),
            Some(Position::Right),
        );
        assert!(
            event.is_none(),
            "old relative object sent movement to replacement route"
        );
    }

    #[test]
    fn current_surface_leave_accepts_clone_and_takes_focus_once() {
        let fixture = NativeProxyFixture::new();
        let mut focus = Some((fixture.surfaces[1].clone(), Position::Right));
        let source = fixture.surfaces[1].clone();
        let released = take_focus_on_leave(&mut focus, &source, |focus| &focus.0).unwrap();
        assert_eq!(released.1, Position::Right);
        assert_eq!(released.0, source);
        assert!(focus.is_none());
        assert!(take_focus_on_leave(&mut focus, &source, |focus| &focus.0).is_none());
    }

    #[test]
    fn current_relative_motion_preserves_route_mapping_and_fifo() {
        let fixture = NativeProxyFixture::new();
        let source = fixture.relative[1].clone();
        let mut pending = PendingCaptureEvents::default();
        for index in 0..3 {
            let event = zwp_relative_pointer_v1::Event::RelativeMotion {
                utime_hi: 1,
                utime_lo: 8000 + 1000 * index,
                dx: 40.0,
                dy: -20.0,
                dx_unaccel: 4.25 + f64::from(index),
                dy_unaccel: -2.5,
            };
            pending.push_back(
                relative_motion_event(
                    Some(&fixture.relative[1]),
                    &source,
                    event,
                    Some(Position::Right),
                )
                .unwrap(),
            );
        }
        for index in 0..3 {
            let (pos, event) = pending.pop_front().unwrap().unwrap();
            assert_eq!(pos, Position::Right);
            assert!(
                matches!(event, CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { time, dx, dy }))
                if time == (((1u64 << 32) + 8000 + 1000 * index) / 1000) as u32
                && dx == 4.25 + index as f64 && dy == -2.5)
            );
        }
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn retired_relative_source_and_absent_focus_cannot_emit_motion() {
        let fixture = NativeProxyFixture::new();
        fixture.relative[0].destroy();
        assert!(
            relative_motion_event(
                Some(&fixture.relative[1]),
                &fixture.relative[0],
                native_motion(),
                Some(Position::Right),
            )
            .is_none()
        );
        assert!(
            relative_motion_event(
                None,
                &fixture.relative[1],
                native_motion(),
                Some(Position::Right),
            )
            .is_none()
        );
        assert!(
            relative_motion_event(
                Some(&fixture.relative[1]),
                &fixture.relative[1],
                native_motion(),
                None,
            )
            .is_none()
        );
    }

    #[test]
    fn native_source_identity_rejects_replaced_pointer_even_with_recycled_id() {
        use wayland_client::Proxy;
        let mut fixture = NativeProxyFixture::new();
        assert!(capture_source_matches(
            Some(&fixture.pointers[1]),
            &fixture.pointers[1].clone()
        ));
        assert!(!capture_source_matches(
            Some(&fixture.pointers[1]),
            &fixture.pointers[0]
        ));
        assert!(!capture_source_matches(None, &fixture.pointers[1]));
        let retired = fixture.pointers[0].clone();
        let id = retired.id().protocol_id();
        retired.release();
        fixture.acknowledge_deleted_id(id);
        let replacement = fixture.seat.get_pointer(&fixture.qh, ());
        assert_eq!(
            id,
            replacement.id().protocol_id(),
            "fixture did not recycle native ID"
        );
        assert!(!capture_source_matches(Some(&replacement), &retired));
        assert!(capture_source_matches(
            Some(&replacement),
            &replacement.clone()
        ));
    }

    #[test]
    fn seat_duplicate_capabilities_preserve_owned_devices() {
        let fixture = NativeProxyFixture::new();
        let mut pointer = Some(fixture.pointers[0].clone());
        let mut keyboard = Some(fixture.seat.get_keyboard(&fixture.qh, ()));
        let old_pointer = pointer.clone();
        let old_keyboard = keyboard.clone();
        for _ in 0..32 {
            update_seat_devices(
                &mut pointer,
                &mut keyboard,
                wl_seat::Capability::Pointer | wl_seat::Capability::Keyboard,
                || fixture.seat.get_pointer(&fixture.qh, ()),
                || fixture.seat.get_keyboard(&fixture.qh, ()),
                |pointer| pointer.release(),
                |keyboard| keyboard.release(),
            );
        }
        assert_eq!(pointer, old_pointer, "duplicate notice replaced pointer");
        assert_eq!(keyboard, old_keyboard, "duplicate notice replaced keyboard");
    }

    #[test]
    fn seat_keyboard_creation_is_owned_until_capability_loss() {
        let fixture = NativeProxyFixture::new();
        let mut pointer: Option<WlPointer> = None;
        let mut keyboard: Option<WlKeyboard> = None;
        let created = std::cell::Cell::new(0);
        let released = std::cell::Cell::new(0);
        for capability in [wl_seat::Capability::Keyboard, wl_seat::Capability::Keyboard] {
            update_seat_devices(
                &mut pointer,
                &mut keyboard,
                capability,
                || panic!("pointer capability unavailable"),
                || {
                    created.set(created.get() + 1);
                    fixture.seat.get_keyboard(&fixture.qh, ())
                },
                |_| panic!("no pointer"),
                |keyboard| {
                    released.set(released.get() + 1);
                    keyboard.release();
                },
            );
            assert!(keyboard.is_some(), "created keyboard has no owner");
        }
        assert_eq!(created.get(), 1);
        update_seat_devices(
            &mut pointer,
            &mut keyboard,
            wl_seat::Capability::empty(),
            || panic!("no capability"),
            || panic!("no capability"),
            |_| panic!("no pointer"),
            |keyboard| {
                released.set(released.get() + 1);
                keyboard.release();
            },
        );
        assert!(keyboard.is_none());
        assert_eq!(released.get(), 1);
    }

    #[test]
    fn seat_pointer_capability_loss_releases_owned_pointer_once() {
        let fixture = NativeProxyFixture::new();
        let mut pointer = Some(fixture.pointers[0].clone());
        let mut keyboard: Option<WlKeyboard> = None;
        let released = std::cell::Cell::new(0);
        for _ in 0..2 {
            update_seat_devices(
                &mut pointer,
                &mut keyboard,
                wl_seat::Capability::empty(),
                || panic!("no capability"),
                || panic!("no capability"),
                |pointer| {
                    released.set(released.get() + 1);
                    pointer.release();
                },
                |_| panic!("no keyboard"),
            );
        }
        assert!(pointer.is_none(), "lost pointer capability kept old proxy");
        assert_eq!(released.get(), 1);
    }

    #[test]
    fn seat_active_loss_reports_failure_before_queued_key_and_latches() {
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((
            Position::Left,
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                time: 1,
                key: 29,
                state: 1,
            })),
        ));
        assert!(queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::Pointer,
            true,
            true,
            true
        ));
        assert!(matches!(
            pending.pop_front(),
            Some(Err(CaptureError::LayerShellSeatCapabilityLost {
                lost: "keyboard"
            }))
        ));
        assert!(pending.failed && pending.pop_front().is_none());
        assert!(!pending.push_back((Position::Left, CaptureEvent::Begin(0.5))));
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn seat_queued_capture_loss_reports_failure_without_focus() {
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((Position::Left, CaptureEvent::Begin(0.25)));
        assert!(queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::empty(),
            true,
            true,
            false
        ));
        assert!(matches!(
            pending.pop_front(),
            Some(Err(CaptureError::LayerShellSeatCapabilityLost {
                lost: "pointer and keyboard"
            }))
        ));
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn seat_idle_loss_and_regain_keep_backend_usable() {
        use wayland_client::Proxy;
        let fixture = NativeProxyFixture::new();
        let old_pointer = fixture.pointers[0].clone();
        let old_keyboard = fixture.seat.get_keyboard(&fixture.qh, ());
        let mut pointer = Some(old_pointer.clone());
        let mut keyboard = Some(old_keyboard.clone());
        let mut pending = PendingCaptureEvents::default();
        assert!(!queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::empty(),
            true,
            true,
            false
        ));
        update_seat_devices(
            &mut pointer,
            &mut keyboard,
            wl_seat::Capability::empty(),
            || panic!("unavailable"),
            || panic!("unavailable"),
            |pointer| pointer.release(),
            |keyboard| keyboard.release(),
        );
        assert!(pointer.is_none() && keyboard.is_none());
        assert!(!old_pointer.is_alive() && !old_keyboard.is_alive());
        assert!(!pending.failed && pending.pop_front().is_none());
        update_seat_devices(
            &mut pointer,
            &mut keyboard,
            wl_seat::Capability::Pointer | wl_seat::Capability::Keyboard,
            || fixture.seat.get_pointer(&fixture.qh, ()),
            || fixture.seat.get_keyboard(&fixture.qh, ()),
            |pointer| pointer.release(),
            |keyboard| keyboard.release(),
        );
        assert!(pointer.as_ref().unwrap().is_alive() && keyboard.as_ref().unwrap().is_alive());
        assert!(!capture_source_matches(pointer.as_ref(), &old_pointer));
        assert!(!capture_source_matches(keyboard.as_ref(), &old_keyboard));
        assert!(!pending.push_back((Position::Right, CaptureEvent::Begin(0.75))));
        assert!(pending.pop_front().unwrap().is_ok());
    }

    #[test]
    fn seat_active_pointer_loss_is_fused_and_requires_new_queue() {
        let mut pending = PendingCaptureEvents::default();
        assert!(queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::Keyboard,
            true,
            true,
            true
        ));
        let mut terminal = false;
        let result = poll_capture_stream(&mut terminal, || Poll::Ready(pending.pop_front()));
        assert!(matches!(
            result,
            Poll::Ready(Some(Err(CaptureError::LayerShellSeatCapabilityLost {
                lost: "pointer"
            })))
        ));
        assert!(terminal);
        assert!(!queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::Pointer | wl_seat::Capability::Keyboard,
            true,
            true,
            true
        ));
        assert!(matches!(
            poll_capture_stream::<()>(&mut terminal, || panic!("failed backend polled")),
            Poll::Ready(None)
        ));
        assert!(!pending.push_back((Position::Right, CaptureEvent::Begin(0.75))));
        assert!(pending.pop_front().is_none());
        let mut replacement = PendingCaptureEvents::default();
        replacement.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        assert!(replacement.pop_front().unwrap().is_ok());
    }

    #[test]
    fn seat_loss_preserves_first_overload_failure() {
        let mut pending = PendingCaptureEvents::default();
        for _ in 0..=MAX_LAYER_SHELL_EVENTS {
            pending.push_back((Position::Left, CaptureEvent::Begin(0.5)));
        }
        assert!(!queue_seat_capability_loss(
            &mut pending,
            wl_seat::Capability::empty(),
            true,
            true,
            true
        ));
        assert!(matches!(
            pending.pop_front(),
            Some(Err(CaptureError::LayerShellQueueOverloaded))
        ));
        assert!(pending.pop_front().is_none());
        assert!(pending.failed);
    }

    fn native_key(state: wl_keyboard::KeyState) -> wl_keyboard::Event {
        wl_keyboard::Event::Key {
            serial: 1,
            time: 42,
            key: 29,
            state: WEnum::Value(state),
        }
    }

    #[test]
    fn seat_keyboard_events_accept_only_current_key_and_modifier_source() {
        let fixture = NativeProxyFixture::new();
        let retired = fixture.seat.get_keyboard(&fixture.qh, ());
        let current = fixture.seat.get_keyboard(&fixture.qh, ());
        for state in [
            wl_keyboard::KeyState::Pressed,
            wl_keyboard::KeyState::Released,
        ] {
            assert!(
                keyboard_capture_event(
                    Some(&current),
                    &retired,
                    native_key(state),
                    Some(Position::Right)
                )
                .is_none()
            );
            let (pos, event) = keyboard_capture_event(
                Some(&current),
                &current.clone(),
                native_key(state),
                Some(Position::Right),
            )
            .unwrap();
            assert_eq!(pos, Position::Right);
            assert!(
                matches!(event, CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key { time: 42, key: 29, state: actual })) if actual == state as u8)
            );
        }
        let modifiers = || wl_keyboard::Event::Modifiers {
            serial: 1,
            mods_depressed: 4,
            mods_latched: 8,
            mods_locked: 16,
            group: 2,
        };
        assert!(
            keyboard_capture_event(Some(&current), &retired, modifiers(), Some(Position::Right))
                .is_none()
        );
        let (pos, event) =
            keyboard_capture_event(Some(&current), &current, modifiers(), Some(Position::Right))
                .unwrap();
        assert_eq!(pos, Position::Right);
        assert!(matches!(
            event,
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Modifiers {
                depressed: 4,
                latched: 8,
                locked: 16,
                group: 2
            }))
        ));
        assert!(
            keyboard_capture_event(
                None,
                &current,
                native_key(wl_keyboard::KeyState::Pressed),
                Some(Position::Right)
            )
            .is_none()
        );
        assert!(
            keyboard_capture_event(
                Some(&current),
                &current,
                native_key(wl_keyboard::KeyState::Pressed),
                None
            )
            .is_none()
        );
    }

    #[test]
    fn seat_capability_addition_does_not_fail_active_capture() {
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        let caps = wl_seat::Capability::Pointer | wl_seat::Capability::Keyboard;
        assert!(!queue_seat_capability_loss(
            &mut pending,
            caps,
            true,
            false,
            true
        ));
        assert!(
            matches!(pending.pop_front(), Some(Ok((Position::Right, CaptureEvent::Begin(t)))) if t == 0.75)
        );
        assert!(!pending.failed);
    }

    #[test]
    fn release_session_discards_old_begin_keys_modifiers_and_motion() {
        let mut pending = PendingCaptureEvents::default();
        for event in [
            CaptureEvent::Begin(0.25),
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                time: 1,
                key: 29,
                state: 1,
            })),
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                time: 2,
                key: 29,
                state: 0,
            })),
            CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Modifiers {
                depressed: 4,
                latched: 0,
                locked: 0,
                group: 0,
            })),
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion {
                time: 3,
                dx: 100.0,
                dy: -50.0,
            })),
        ] {
            pending.push_back((Position::Left, event));
        }
        pending.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        let mut focus = Some(Position::Left);
        let mut scroll_pending = false;
        let mut released = None;
        release_capture_session(&mut focus, &mut pending, &mut scroll_pending, |focus| {
            released = focus
        });
        assert_eq!(released, Some(Position::Left));
        assert!(focus.is_none());
        assert!(
            pending.pop_front().is_none(),
            "old session input remained consumable after release"
        );
    }

    #[test]
    fn release_session_does_not_carry_scroll_marker_into_next_capture() {
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((
            Position::Left,
            CaptureEvent::Input(Event::Pointer(PointerEvent::AxisDiscrete120 {
                axis: 0,
                value: 120,
            })),
        ));
        let mut focus = Some(Position::Left);
        let mut scroll_pending = true;
        release_capture_session(&mut focus, &mut pending, &mut scroll_pending, |_| {});
        assert!(
            !scroll_pending,
            "old discrete wheel marker suppresses next capture's continuous scroll"
        );
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn release_session_preserves_first_failure_and_fused_error() {
        for error in [
            CaptureError::LayerShellQueueOverloaded,
            CaptureError::LayerShellSeatCapabilityLost { lost: "keyboard" },
        ] {
            let expected = error.to_string();
            let mut pending = PendingCaptureEvents::default();
            pending.fail(error);
            let mut focus = Some(Position::Left);
            let mut scroll_pending = true;
            release_capture_session(&mut focus, &mut pending, &mut scroll_pending, |_| {});
            assert!(pending.failed);
            let mut terminal = false;
            let result = poll_capture_stream(&mut terminal, || Poll::Ready(pending.pop_front()));
            let Poll::Ready(Some(Err(error))) = result else {
                panic!("release swallowed pending failure");
            };
            assert_eq!(error.to_string(), expected);
            assert!(matches!(
                poll_capture_stream::<()>(&mut terminal, || panic!("failed stream resumed")),
                Poll::Ready(None)
            ));
            assert!(!pending.push_back((Position::Right, CaptureEvent::Begin(0.75))));
            assert!(pending.pop_front().is_none());
        }
    }

    #[test]
    fn release_session_cuts_old_callbacks_and_allows_new_capture() {
        use wayland_client::Proxy;
        let fixture = NativeProxyFixture::new();
        let keyboard = fixture.seat.get_keyboard(&fixture.qh, ());
        let old_relative = fixture.relative[0].clone();
        let mut relative = Some(old_relative.clone());
        let mut focus = Some(Position::Left);
        let mut scroll_pending = true;
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((Position::Left, CaptureEvent::Begin(0.25)));
        pending.push_back(
            keyboard_capture_event(
                Some(&keyboard),
                &keyboard,
                native_key(wl_keyboard::KeyState::Pressed),
                focus,
            )
            .unwrap(),
        );
        pending.push_back(
            relative_motion_event(relative.as_ref(), &old_relative, native_motion(), focus)
                .unwrap(),
        );
        release_capture_session(&mut focus, &mut pending, &mut scroll_pending, |focused| {
            assert_eq!(focused, Some(Position::Left));
            relative.take().unwrap().destroy();
        });
        assert!(focus.is_none() && !old_relative.is_alive());
        assert!(pending.pop_front().is_none());
        assert!(!pending.failed);
        assert!(
            keyboard_capture_event(
                Some(&keyboard),
                &keyboard,
                native_key(wl_keyboard::KeyState::Released),
                focus
            )
            .is_none()
        );
        assert!(
            relative_motion_event(relative.as_ref(), &old_relative, native_motion(), focus)
                .is_none()
        );

        focus = Some(Position::Right);
        relative = Some(fixture.relative[1].clone());
        pending.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        assert!(
            relative_motion_event(relative.as_ref(), &old_relative, native_motion(), focus)
                .is_none()
        );
        pending.push_back(
            relative_motion_event(
                relative.as_ref(),
                &fixture.relative[1],
                native_motion(),
                focus,
            )
            .unwrap(),
        );
        assert!(
            matches!(pending.pop_front(), Some(Ok((Position::Right, CaptureEvent::Begin(t)))) if t == 0.75)
        );
        assert!(matches!(
            pending.pop_front(),
            Some(Ok((
                Position::Right,
                CaptureEvent::Input(Event::Pointer(PointerEvent::Motion {
                    dx: 4.25,
                    dy: -2.5,
                    ..
                }))
            )))
        ));
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn release_session_without_focus_discards_queue_and_releases_orphan_once() {
        let fixture = NativeProxyFixture::new();
        let mut relative = Some(fixture.relative[0].clone());
        let mut focus: Option<Position> = None;
        let mut pending = PendingCaptureEvents::default();
        let mut scroll_pending = true;
        let mut destroyed = 0;
        pending.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        for _ in 0..2 {
            release_capture_session(&mut focus, &mut pending, &mut scroll_pending, |focused| {
                assert!(focused.is_none());
                if let Some(relative) = relative.take() {
                    relative.destroy();
                    destroyed += 1;
                }
            });
            assert!(pending.pop_front().is_none());
        }
        assert_eq!(destroyed, 1);
        assert!(!scroll_pending && !pending.failed);
    }

    #[test]
    fn wayland_closed_socket_read_is_reported() {
        let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let connection = Connection::from_socket(client).unwrap();
        let guard = connection.prepare_read().unwrap();
        drop(server);
        let result = guard.read();
        assert!(
            result.is_err(),
            "closed socket should produce native read failure"
        );
        assert!(read_wayland_result(result).is_err());
    }

    #[test]
    fn wayland_dispatch_io_error_is_reported() {
        let result = dispatch_wayland_result(Err(DispatchError::Backend(WaylandError::Io(
            io::Error::new(ErrorKind::BrokenPipe, "controlled disconnection"),
        ))));
        assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    }

    #[test]
    fn wayland_flush_protocol_error_is_reported_without_panic() {
        let protocol = wayland_client::backend::protocol::ProtocolError {
            code: 1,
            object_id: 1,
            object_interface: "wl_display".into(),
            message: "controlled protocol failure".into(),
        };
        let result = flush_wayland_result(Err(WaylandError::Protocol(protocol)));
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("controlled protocol failure")
        );
    }
    #[test]
    fn layer_queue_burst_never_retains_more_than_capacity() {
        let mut queue = PendingCaptureEvents::default();
        for _ in 0..8000 {
            queue.push_back((Position::Left, CaptureEvent::Begin(0.5)));
            assert!(
                queue.events.len() <= MAX_LAYER_SHELL_EVENTS,
                "native event queue grew without a limit"
            );
        }
        assert!(queue.failed);
    }

    #[test]
    fn layer_queue_overflow_reports_failure_before_old_input() {
        let mut queue = PendingCaptureEvents::default();
        for _ in 0..MAX_LAYER_SHELL_EVENTS {
            queue.push_back((Position::Left, CaptureEvent::Begin(0.5)));
        }
        let release = CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
            time: 1,
            key: 30,
            state: 0,
        }));
        assert!(queue.push_back((Position::Left, release)));
        assert!(matches!(
            queue.pop_front(),
            Some(Err(CaptureError::LayerShellQueueOverloaded))
        ));
        assert!(queue.pop_front().is_none());
    }

    #[test]
    fn layer_queue_healthy_fifo_reuses_capacity_without_failure() {
        let mut queue = PendingCaptureEvents::default();
        for time in 0..MAX_LAYER_SHELL_EVENTS as u32 {
            assert!(!queue.push_back((
                Position::Left,
                CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                    time,
                    key: 30,
                    state: (time % 2) as u8
                }))
            )));
        }
        assert!(!queue.failed);
        for time in 0..MAX_LAYER_SHELL_EVENTS as u32 {
            assert_eq!(
                queue.pop_front().unwrap().unwrap(),
                (
                    Position::Left,
                    CaptureEvent::Input(Event::Keyboard(KeyboardEvent::Key {
                        time,
                        key: 30,
                        state: (time % 2) as u8
                    }))
                )
            );
        }
        assert!(queue.pop_front().is_none());
        assert!(!queue.push_back((Position::Right, CaptureEvent::Begin(0.75))));
        assert_eq!(
            queue.pop_front().unwrap().unwrap(),
            (Position::Right, CaptureEvent::Begin(0.75))
        );
    }

    #[test]
    fn layer_queue_overload_trips_once_and_requires_new_queue() {
        let mut queue = PendingCaptureEvents::default();
        let mut releases = 0;
        for _ in 0..8000 {
            if queue.push_back((Position::Left, CaptureEvent::Begin(0.5))) {
                releases += 1;
            }
        }
        assert_eq!(releases, 1);
        assert!(queue.events.is_empty());
        assert!(matches!(
            queue.pop_front(),
            Some(Err(CaptureError::LayerShellQueueOverloaded))
        ));
        assert!(queue.pop_front().is_none());
        assert!(!queue.push_back((Position::Left, CaptureEvent::Begin(0.5))));
        assert!(queue.events.is_empty());
        let mut replacement = PendingCaptureEvents::default();
        assert!(!replacement.push_back((Position::Right, CaptureEvent::Begin(0.5))));
        assert!(!replacement.failed);
        assert!(matches!(replacement.pop_front(), Some(Ok(_))));
    }

    #[test]
    fn layer_queue_overload_terminates_stream_before_old_events() {
        let mut queue = PendingCaptureEvents::default();
        for _ in 0..=MAX_LAYER_SHELL_EVENTS {
            queue.push_back((Position::Left, CaptureEvent::Begin(0.5)));
        }
        let mut terminated = false;
        assert!(matches!(
            poll_capture_stream(&mut terminated, || Poll::Ready(queue.pop_front())),
            Poll::Ready(Some(Err(CaptureError::LayerShellQueueOverloaded)))
        ));
        assert!(terminated);
        assert!(matches!(
            poll_capture_stream::<()>(&mut terminated, || panic!(
                "overloaded native backend must not be polled"
            )),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn layer_retire_unrelated_client_preserves_focus_and_capture() {
        let mut windows = vec![Position::Left, Position::Right, Position::Left];
        let mut focus = Some(Position::Right);
        let mut pending = PendingCaptureEvents::default();
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            Some(Position::Left),
            |position| *position,
            |_| panic!("unrelated live capture must remain active"),
        );
        assert_eq!(focus, Some(Position::Right));
        assert_eq!(windows, vec![Position::Right]);
    }

    #[test]
    fn layer_retire_focused_client_releases_before_window_drop() {
        use std::{cell::RefCell, rc::Rc};
        struct TestWindow(Rc<RefCell<Vec<&'static str>>>);
        impl Drop for TestWindow {
            fn drop(&mut self) {
                self.0.borrow_mut().push("window destroyed");
            }
        }
        let history = Rc::new(RefCell::new(Vec::new()));
        let window = Rc::new(TestWindow(history.clone()));
        let weak = Rc::downgrade(&window);
        let mut windows = vec![window.clone()];
        let mut focus = Some(window);
        let mut pending = PendingCaptureEvents::default();
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            Some(Position::Left),
            |_| Position::Left,
            |focus| {
                assert!(focus.is_some());
                assert!(weak.upgrade().is_some(), "surface destroyed before release");
                history.borrow_mut().push("capture released");
            },
        );
        assert!(focus.is_none() && windows.is_empty());
        assert!(weak.upgrade().is_none());
        assert_eq!(
            *history.borrow(),
            vec!["capture released", "window destroyed"]
        );
    }

    #[test]
    fn layer_retire_output_rebuild_clears_focus_and_old_events() {
        let mut windows = vec![Position::Left, Position::Right];
        let mut focus = Some(Position::Left);
        let mut pending = PendingCaptureEvents::default();
        pending.push_back((Position::Left, CaptureEvent::Begin(0.25)));
        pending.push_back((Position::Right, CaptureEvent::Begin(0.75)));
        let mut released = false;
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            None,
            |position| *position,
            |focus| {
                assert_eq!(focus, Some(Position::Left));
                released = true;
            },
        );
        assert!(released && focus.is_none() && windows.is_empty());
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn layer_retire_deleted_route_discards_only_its_queued_events() {
        let mut windows = vec![Position::Left, Position::Right];
        let mut focus = Some(Position::Right);
        let mut pending = PendingCaptureEvents::default();
        for (position, t) in [
            (Position::Right, 0.1),
            (Position::Left, 0.2),
            (Position::Right, 0.3),
            (Position::Left, 0.4),
        ] {
            pending.push_back((position, CaptureEvent::Begin(t)));
        }
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            Some(Position::Left),
            |position| *position,
            |_| panic!("unrelated focus"),
        );
        for t in [0.1, 0.3] {
            let (pos, event) = pending.pop_front().unwrap().unwrap();
            assert_eq!(pos, Position::Right);
            assert!(matches!(event, CaptureEvent::Begin(actual) if actual == t));
        }
        assert!(pending.pop_front().is_none());
        assert_eq!(focus, Some(Position::Right));
    }

    #[test]
    fn layer_retire_stale_focus_not_in_window_list_still_releases() {
        let mut windows = vec![Position::Right];
        let mut focus = Some(Position::Left);
        let mut pending = PendingCaptureEvents::default();
        let mut released = None;
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            Some(Position::Left),
            |position| *position,
            |focus| released = focus,
        );
        assert_eq!(released, Some(Position::Left));
        assert!(focus.is_none());
        assert_eq!(windows, vec![Position::Right]);
    }

    #[test]
    fn layer_retire_missing_focus_cleans_orphans_without_double_release() {
        let mut windows = vec![Position::Left];
        let mut focus = None;
        let mut pending = PendingCaptureEvents::default();
        let mut resource = Some(7);
        let mut released = Vec::new();
        for _ in 0..2 {
            retire_capture_windows(
                &mut windows,
                &mut focus,
                &mut pending,
                Some(Position::Left),
                |position| *position,
                |focus| {
                    assert!(focus.is_none());
                    if let Some(resource) = resource.take() {
                        released.push(resource);
                    }
                },
            );
        }
        assert_eq!(released, vec![7]);
        assert!(windows.is_empty());
    }

    #[test]
    fn layer_retire_rebuild_does_not_hide_queue_overload() {
        let mut windows = vec![Position::Left];
        let mut focus = None;
        let mut pending = PendingCaptureEvents::default();
        for _ in 0..=MAX_LAYER_SHELL_EVENTS {
            pending.push_back((Position::Left, CaptureEvent::Begin(0.5)));
        }
        retire_capture_windows(
            &mut windows,
            &mut focus,
            &mut pending,
            None,
            |position| *position,
            |_| {},
        );
        assert!(matches!(
            pending.pop_front(),
            Some(Err(CaptureError::LayerShellQueueOverloaded))
        ));
        assert!(pending.failed);
        assert!(!pending.push_back((Position::Right, CaptureEvent::Begin(0.5))));
        assert!(pending.pop_front().is_none());
    }

    #[test]
    fn layer_ungrab_sole_focus_lives_through_capture_resource_release() {
        use std::rc::Rc;
        let focus = Rc::new(7);
        let weak = Rc::downgrade(&focus);
        ungrab_resources(
            Some(focus),
            |focus| assert_eq!(**focus, 7),
            || {
                assert!(
                    weak.upgrade().is_some(),
                    "surface dropped before native resource release"
                )
            },
        );
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn layer_ungrab_without_focus_still_releases_all_resources() {
        let mut resources = [Some(1), Some(2), Some(3)];
        ungrab_resources(
            None::<()>,
            |_| panic!("no focused surface exists"),
            || {
                for resource in &mut resources {
                    resource.take();
                }
            },
        );
        assert!(
            resources.iter().all(Option::is_none),
            "missing focus skipped capture resource cleanup"
        );
    }

    #[test]
    fn layer_terminate_marks_stream_and_runs_cleanup() {
        let mut terminated = false;
        let mut queued = vec![1, 2, 3];
        terminate_capture(&mut terminated, || {
            queued.clear();
            Ok(())
        })
        .unwrap();
        assert!(terminated, "terminate left the stream pollable");
        assert!(queued.is_empty());
    }

    #[test]
    fn layer_ungrab_focus_release_precedes_other_resources() {
        let order = std::cell::RefCell::new(Vec::new());
        ungrab_resources(
            Some(7),
            |focus| {
                assert_eq!(*focus, 7);
                order.borrow_mut().push("focus");
            },
            || order.borrow_mut().push("resources"),
        );
        assert_eq!(*order.borrow(), vec!["focus", "resources"]);
    }

    #[test]
    fn layer_ungrab_repeated_cleanup_takes_each_resource_once() {
        let mut resources = [Some(1), Some(2), Some(3)];
        let mut destroyed = Vec::new();
        for _ in 0..2 {
            ungrab_resources(
                None::<()>,
                |_| unreachable!(),
                || {
                    for resource in &mut resources {
                        if let Some(id) = resource.take() {
                            destroyed.push(id);
                        }
                    }
                },
            );
        }
        assert_eq!(destroyed, vec![1, 2, 3]);
        assert!(resources.iter().all(Option::is_none));
    }

    #[test]
    fn layer_terminate_flush_failure_preserves_error_and_terminal_state() {
        let mut terminated = false;
        let mut queued = vec![1, 2, 3];
        let error = terminate_capture(&mut terminated, || {
            queued.clear();
            Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "controlled flush failure",
            ))
        })
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::BrokenPipe);
        assert!(terminated && queued.is_empty());
        assert!(matches!(
            poll_capture_stream::<()>(&mut terminated, || panic!(
                "cleanup failure must not resume polling"
            )),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn layer_terminate_already_failed_stream_still_cleans_resources() {
        let mut terminated = true;
        let mut cleaned = false;
        terminate_capture(&mut terminated, || {
            cleaned = true;
            Ok(())
        })
        .unwrap();
        assert!(cleaned && terminated);
    }

    fn protocol_failure() -> WaylandError {
        WaylandError::Protocol(wayland_client::backend::protocol::ProtocolError {
            code: 1,
            object_id: 1,
            object_interface: "wl_display".into(),
            message: "controlled protocol failure".into(),
        })
    }

    #[test]
    fn wayland_read_and_dispatch_protocol_errors_are_reported() {
        assert!(
            read_wayland_result(Err(protocol_failure()))
                .unwrap_err()
                .to_string()
                .contains("controlled protocol failure")
        );
        assert!(dispatch_wayland_result(Err(DispatchError::Backend(protocol_failure()))).is_err());
    }

    #[test]
    fn wayland_success_and_read_would_block_keep_existing_behavior() {
        assert!(read_wayland_result(Ok(3)).is_ok());
        assert!(dispatch_wayland_result(Ok(3)).is_ok());
        assert!(flush_wayland_result(Ok(())).is_ok());
        assert!(
            read_wayland_result(Err(WaylandError::Io(io::Error::from(
                ErrorKind::WouldBlock
            ))))
            .is_ok()
        );
        assert_eq!(
            flush_wayland_result(Err(WaylandError::Io(io::Error::from(
                ErrorKind::WouldBlock
            ))))
            .unwrap_err()
            .kind(),
            ErrorKind::WouldBlock
        );
    }

    #[test]
    fn wayland_stream_reports_fatal_error_once_and_stops_polling() {
        let mut terminated = false;
        let error = read_wayland_result(Err(WaylandError::Io(io::Error::from(
            ErrorKind::BrokenPipe,
        ))))
        .unwrap_err();
        let result =
            poll_capture_stream::<()>(&mut terminated, || Poll::Ready(Some(Err(error.into()))));
        assert!(
            matches!(result, Poll::Ready(Some(Err(CaptureError::Io(ref error)))) if error.kind() == ErrorKind::BrokenPipe)
        );
        assert!(terminated);
        assert!(matches!(
            poll_capture_stream::<()>(&mut terminated, || panic!(
                "terminal backend must not read again"
            )),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn wayland_stream_pending_and_healthy_events_are_not_terminal() {
        let mut terminated = false;
        assert!(matches!(
            poll_capture_stream::<()>(&mut terminated, || Poll::Pending),
            Poll::Pending
        ));
        assert!(!terminated);
        assert!(matches!(
            poll_capture_stream(&mut terminated, || Poll::Ready(Some(Ok(7)))),
            Poll::Ready(Some(Ok(7)))
        ));
        assert!(!terminated);
    }
}
