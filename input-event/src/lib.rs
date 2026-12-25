use std::fmt::{self, Display};

pub mod diagnostics;
pub mod error;
pub mod scancode;

/// Physical modifiers which can stay down across an edge crossing. Lock
/// keys are synchronized separately and must never be replayed as presses.
pub const HELD_MODIFIERS: &[scancode::Linux] = &[
    scancode::Linux::KeyLeftShift,
    scancode::Linux::KeyRightShift,
    scancode::Linux::KeyLeftCtrl,
    scancode::Linux::KeyRightCtrl,
    scancode::Linux::KeyLeftAlt,
    scancode::Linux::KeyRightalt,
    scancode::Linux::KeyLeftMeta,
    scancode::Linux::KeyRightmeta,
];

/// DISPLAY alone is also present on XWayland.
pub fn native_x11_session() -> bool {
    std::env::var("XDG_SESSION_TYPE").as_deref() == Ok("x11")
        && std::env::var_os("DISPLAY").is_some_and(|s| !s.is_empty())
        && std::env::var_os("WAYLAND_DISPLAY").is_none_or(|s| s.is_empty())
}

static CLIPBOARD_SEQUENCE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
pub fn clipboard_selection_changed() {
    CLIPBOARD_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}
pub fn clipboard_selection_sequence() -> u32 {
    CLIPBOARD_SEQUENCE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Windows permits separate clipboard handles to interfere within one process.
/// Share one guard between the monitor and incoming clipboard writer.
pub fn clipboard_access() -> std::sync::MutexGuard<'static, ()> {
    static ACCESS: std::sync::Mutex<()> = std::sync::Mutex::new(());
    ACCESS.lock().unwrap_or_else(|error| {
        log::error!("clipboard access guard was poisoned: {error}");
        error.into_inner()
    })
}

#[cfg(all(unix, feature = "libei", not(target_os = "macos")))]
mod libei;

/// Largest code in the Linux EV_KEY namespace shared by keyboard and buttons.
/// Keep reserved in-range codes available rather than requiring enum membership.
pub const MAX_EVDEV_CODE: u32 = 0x2ff;

// FIXME
pub const BTN_LEFT: u32 = 0x110;
pub const BTN_RIGHT: u32 = 0x111;
pub const BTN_MIDDLE: u32 = 0x112;
pub const BTN_BACK: u32 = 0x113;
pub const BTN_FORWARD: u32 = 0x114;

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum PointerEvent {
    /// relative motion event
    Motion { time: u32, dx: f64, dy: f64 },
    /// mouse button event
    Button { time: u32, button: u32, state: u32 },
    /// axis event, scroll event for touchpads
    ///
    /// Positive is down/right, and the value is the direction the content
    /// moves on the host, its Natural scrolling already applied. Receivers
    /// reproduce it without applying their own.
    Axis { time: u32, axis: u8, value: f64 },
    /// discrete axis event, scroll event for mice - 120 = one scroll tick,
    /// same direction convention as [`PointerEvent::Axis`]
    AxisDiscrete120 { axis: u8, value: i32 },
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum KeyboardEvent {
    /// a key press / release event
    Key { time: u32, key: u32, state: u8 },
    /// modifiers changed state
    Modifiers {
        depressed: u32,
        latched: u32,
        locked: u32,
        group: u32,
    },
}

#[derive(Debug, PartialEq, Clone)]
pub enum ClipboardEvent {
    /// text content from clipboard
    Text(String),
    /// image content from clipboard, PNG-encoded
    Image(Vec<u8>),
    /// files copied in a file manager; the receiver writes them to
    /// its downloads directory and puts them on its own clipboard
    Files(Vec<ClipboardFile>),
}

/// one file inside a [`ClipboardEvent::Files`] payload
#[derive(Debug, PartialEq, Clone)]
pub struct ClipboardFile {
    /// bare file name, no directory components
    pub name: String,
    /// Local source or completed download; never included in network messages.
    pub path: std::path::PathBuf,
    pub size: u64,
    pub modified_ns: u128,
}

impl ClipboardFile {
    /// Snapshot a file version without reading its contents.
    pub fn from_path(path: std::path::PathBuf) -> std::io::Result<Self> {
        let metadata = path.metadata()?;
        if !metadata.is_file() {
            return Err(std::io::Error::other("clipboard entry is not a file"));
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| std::io::Error::other("invalid clipboard file name"))?
            .to_owned();
        let modified_ns = metadata
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(std::io::Error::other)?
            .as_nanos();
        Ok(Self {
            name,
            path,
            size: metadata.len(),
            modified_ns,
        })
    }
}

/// Maximum encoded text/image payload. Files use a separate stream.
pub const MAX_CLIPBOARD_TRANSFER_SIZE: usize = 256 * 1024 * 1024;

/// the kind of payload a [`ClipboardEvent`] carries
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ClipboardContentKind {
    Text,
    Image,
    Files,
}

impl ClipboardEvent {
    pub fn kind(&self) -> ClipboardContentKind {
        match self {
            ClipboardEvent::Text(_) => ClipboardContentKind::Text,
            ClipboardEvent::Image(_) => ClipboardContentKind::Image,
            ClipboardEvent::Files(_) => ClipboardContentKind::Files,
        }
    }

    /// size of the content in bytes (text characters / PNG bytes / file data)
    pub fn content_len(&self) -> usize {
        match self {
            ClipboardEvent::Text(t) => t.len(),
            ClipboardEvent::Image(png) => png.len(),
            ClipboardEvent::Files(files) => files.iter().map(|f| f.size as usize).sum(),
        }
    }
}

/// encode raw RGBA pixels into a PNG byte stream for [`ClipboardEvent::Image`]
pub fn encode_image_rgba(width: u32, height: u32, rgba: &[u8]) -> Option<Vec<u8>> {
    let mut png = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut png, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header().ok()?;
        writer.write_image_data(rgba).ok()?;
    }
    Some(png)
}

/// decode a [`ClipboardEvent::Image`] PNG payload into (width, height, RGBA pixels)
pub fn decode_image_rgba(png: &[u8]) -> Option<(u32, u32, Vec<u8>)> {
    let decoder = png::Decoder::new(png);
    let mut reader = decoder.read_info().ok()?;
    let mut buf = vec![0u8; reader.output_buffer_size()];
    let info = reader.next_frame(&mut buf).ok()?;
    buf.truncate(info.buffer_size());
    Some((info.width, info.height, buf))
}

#[derive(PartialEq, Debug, Clone)]
pub enum Event {
    /// pointer event (motion / button / axis)
    Pointer(PointerEvent),
    /// keyboard events (key / modifiers)
    Keyboard(KeyboardEvent),
    /// clipboard events
    Clipboard(ClipboardEvent),
}

impl Display for PointerEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PointerEvent::Motion { time: _, dx, dy } => write!(f, "motion({dx},{dy})"),
            PointerEvent::Button {
                time: _,
                button,
                state,
            } => {
                let str = match *button {
                    BTN_LEFT => Some("left"),
                    BTN_RIGHT => Some("right"),
                    BTN_MIDDLE => Some("middle"),
                    BTN_FORWARD => Some("forward"),
                    BTN_BACK => Some("back"),
                    _ => None,
                };
                if let Some(button) = str {
                    write!(f, "button({button}, {state})")
                } else {
                    write!(f, "button({button}, {state}")
                }
            }
            PointerEvent::Axis {
                time: _,
                axis,
                value,
            } => write!(f, "scroll({axis}, {value})"),
            PointerEvent::AxisDiscrete120 { axis, value } => {
                write!(f, "scroll-120 ({axis}, {value})")
            }
        }
    }
}

impl Display for KeyboardEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyboardEvent::Key {
                time: _,
                key,
                state,
            } => {
                let scan = scancode::Linux::try_from(*key);
                if let Ok(scan) = scan {
                    write!(f, "key({scan:?}, {state})")
                } else {
                    write!(f, "key({key}, {state})")
                }
            }
            KeyboardEvent::Modifiers {
                depressed: mods_depressed,
                latched: mods_latched,
                locked: mods_locked,
                group,
            } => write!(
                f,
                "modifiers({mods_depressed},{mods_latched},{mods_locked},{group})"
            ),
        }
    }
}

impl Display for ClipboardEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClipboardEvent::Text(text) => {
                let preview = if text.len() > 50 {
                    // byte 50 can fall inside a multi-byte UTF-8
                    // character; slice at the boundary instead
                    let end = text.floor_char_boundary(50);
                    format!("{}...", &text[..end])
                } else {
                    text.clone()
                };
                write!(f, "clipboard(text: {})", preview)
            }
            ClipboardEvent::Image(png) => {
                write!(f, "clipboard(image: {} bytes)", png.len())
            }
            ClipboardEvent::Files(files) => {
                let names: Vec<&str> = files.iter().take(3).map(|f| f.name.as_str()).collect();
                let suffix = if files.len() > 3 { ", ..." } else { "" };
                write!(f, "clipboard(files: {}{})", names.join(", "), suffix)
            }
        }
    }
}

impl Event {
    /// Validate input transitions and numeric pointer payloads before delivery.
    pub fn validate_input(&self) -> Result<(), error::InvalidInputEvent> {
        use error::InvalidInputEvent;
        self.validate_transition()?;
        match self {
            Self::Pointer(PointerEvent::Motion { dx, dy, .. }) => {
                if !dx.is_finite() || !dy.is_finite() {
                    return Err(InvalidInputEvent::NonFiniteMotion);
                }
            }
            Self::Pointer(PointerEvent::Axis { axis, value, .. }) => {
                if *axis > 1 {
                    return Err(InvalidInputEvent::Axis(*axis));
                }
                if !value.is_finite() {
                    return Err(InvalidInputEvent::NonFiniteScroll);
                }
            }
            Self::Pointer(PointerEvent::AxisDiscrete120 { axis, .. }) if *axis > 1 => {
                return Err(InvalidInputEvent::Axis(*axis));
            }
            _ => {}
        }
        Ok(())
    }

    /// Validate the bounded EV_KEY code domain and press/release wire states.
    /// This does not validate motion, modifier or clipboard payloads.
    pub fn validate_transition(&self) -> Result<(), error::InvalidInputEvent> {
        use error::InvalidInputEvent;
        match self {
            Self::Keyboard(KeyboardEvent::Key { key, state, .. }) => {
                if *key > MAX_EVDEV_CODE {
                    return Err(InvalidInputEvent::CodeOutOfRange(*key));
                }
                if *state > 1 {
                    return Err(InvalidInputEvent::KeyState(*state));
                }
            }
            Self::Pointer(PointerEvent::Button { button, state, .. }) => {
                if *button > MAX_EVDEV_CODE {
                    return Err(InvalidInputEvent::CodeOutOfRange(*button));
                }
                if *state > 1 {
                    return Err(InvalidInputEvent::ButtonState(*state));
                }
            }
            _ => {}
        }
        Ok(())
    }
}

impl Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::Pointer(p) => write!(f, "{p}"),
            Event::Keyboard(k) => write!(f, "{k}"),
            Event::Clipboard(c) => write!(f, "{c}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ClipboardEvent;

    #[test]
    fn display_truncates_long_ascii_text() {
        let event = ClipboardEvent::Text("a".repeat(60));
        assert_eq!(
            event.to_string(),
            format!("clipboard(text: {}...)", "a".repeat(50))
        );
    }

    #[test]
    fn display_truncates_at_char_boundary_for_multibyte_text() {
        // 20 CJK chars = 60 UTF-8 bytes; byte 50 falls inside the 17th
        // char, so the preview must stop at byte 48 without panicking
        let event = ClipboardEvent::Text("中".repeat(20));
        let expected = format!("clipboard(text: {}...)", "中".repeat(16));
        assert_eq!(event.to_string(), expected);
    }

    #[test]
    fn display_handles_mixed_multibyte_text() {
        let text = "中🙂".repeat(13); // 91 bytes
        let event = ClipboardEvent::Text(text.clone());
        let display = event.to_string();
        assert!(display.starts_with("clipboard(text: "));
        assert!(display.ends_with("...)"));
    }

    #[test]
    fn display_keeps_short_text_intact() {
        let event = ClipboardEvent::Text("short 中文".to_string());
        assert_eq!(event.to_string(), "clipboard(text: short 中文)");
    }
}
