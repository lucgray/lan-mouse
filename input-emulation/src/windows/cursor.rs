use super::EmulationHandle;
use std::{collections::HashSet, sync::mpsc, thread, time::Duration};
use windows::{
    Win32::{
        Foundation::{COLORREF, HWND, POINT, RECT, SIZE},
        Graphics::Gdi::{
            CreateCompatibleBitmap, CreateCompatibleDC, CreateSolidBrush, DeleteDC, DeleteObject,
            FillRect, GetDC, ReleaseDC, SelectObject,
        },
        UI::{
            HiDpi::{DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2, SetThreadDpiAwarenessContext},
            WindowsAndMessaging::*,
        },
    },
    core::{Error, Result, w},
};

#[derive(Default)]
pub(super) struct SoftwareCursor {
    peers: HashSet<EmulationHandle>,
    // Dropping the last sender wakes the window thread, also on backend drop.
    worker: Option<mpsc::Sender<()>>,
}

impl SoftwareCursor {
    pub fn enter(&mut self, handle: EmulationHandle, enabled: bool) {
        self.peers.insert(handle);
        self.update(enabled);
    }

    pub fn leave(&mut self, handle: EmulationHandle) {
        self.peers.remove(&handle);
        if self.peers.is_empty() {
            self.worker = None;
        }
    }

    pub fn update(&mut self, enabled: bool) {
        if !enabled || self.peers.is_empty() {
            self.worker = None;
        } else if self.worker.is_none() {
            let (tx, rx) = mpsc::channel();
            // Never create windows on the input thread: it switches desktops.
            match thread::Builder::new()
                .name("software-cursor".into())
                .spawn(move || {
                    if let Err(e) = run(rx) {
                        log::warn!("Windows software cursor stopped: {e}");
                    }
                }) {
                Ok(_) => self.worker = Some(tx),
                Err(e) => log::warn!("Could not start Windows software cursor: {e}"),
            }
        }
    }
}

fn target(info: &CURSORINFO, hotspot: POINT) -> Option<(i32, i32)> {
    // A touch/pen-suppressed pointer is not a missing mouse.
    (info.flags.0 == 0).then(|| {
        (
            info.ptScreenPos.x - hotspot.x,
            info.ptScreenPos.y - hotspot.y,
        )
    })
}

fn run(stop: mpsc::Receiver<()>) -> Result<()> {
    // SAFETY: the popup is owned, pumped and destroyed on this thread only.
    // It is never activated, never accepts clicks and has no user data.
    unsafe {
        let _ = SetThreadDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2);
        let hwnd = CreateWindowExW(
            WS_EX_LAYERED | WS_EX_TRANSPARENT | WS_EX_NOACTIVATE | WS_EX_TOOLWINDOW | WS_EX_TOPMOST,
            w!("STATIC"),
            w!(""),
            WS_POPUP,
            0,
            0,
            0,
            0,
            None,
            None,
            None,
            None,
        )?;
        let result = draw_arrow(hwnd).and_then(|hotspot| follow(hwnd, hotspot, stop));
        DestroyWindow(hwnd)?;
        result
    }
}

fn follow(hwnd: HWND, hotspot: POINT, stop: mpsc::Receiver<()>) -> Result<()> {
    let mut previous = None;
    let mut info = CURSORINFO {
        cbSize: size_of::<CURSORINFO>() as u32,
        ..Default::default()
    };
    while matches!(
        stop.recv_timeout(Duration::from_millis(16)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ) {
        // SAFETY: handles and message buffers are local to the popup thread.
        unsafe {
            let mut msg = MSG::default();
            while PeekMessageW(&mut msg, None, 0, 0, PM_REMOVE).as_bool() {
                if msg.message == WM_QUIT {
                    return Ok(());
                }
                DispatchMessageW(&msg);
            }
            // A locked desktop can deny the query. Never leave a stale arrow.
            let next = GetCursorInfo(&mut info)
                .ok()
                .and_then(|_| target(&info, hotspot));
            if previous != next {
                if let Some((x, y)) = next {
                    SetWindowPos(
                        hwnd,
                        Some(HWND_TOPMOST),
                        x,
                        y,
                        0,
                        0,
                        SWP_NOACTIVATE | SWP_NOSIZE | SWP_SHOWWINDOW,
                    )?;
                } else {
                    let _ = ShowWindow(hwnd, SW_HIDE);
                }
                previous = next;
            }
        }
    }
    Ok(())
}

fn draw_arrow(hwnd: HWND) -> Result<POINT> {
    // SAFETY: LoadCursor returns a shared cursor. GetIconInfo creates private
    // bitmaps. Restore the DC selection before freeing all temporary objects.
    unsafe {
        let arrow = HICON(LoadCursorW(None, IDC_ARROW)?.0);
        let mut icon = ICONINFO::default();
        GetIconInfo(arrow, &mut icon)?;
        let hotspot = POINT {
            x: icon.xHotspot as i32,
            y: icon.yHotspot as i32,
        };
        let _ = DeleteObject(icon.hbmMask.into());
        if !icon.hbmColor.is_invalid() {
            let _ = DeleteObject(icon.hbmColor.into());
        }
        let size = SIZE {
            cx: GetSystemMetrics(SM_CXCURSOR),
            cy: GetSystemMetrics(SM_CYCURSOR),
        };
        let screen = GetDC(None);
        if screen.is_invalid() {
            return Err(Error::from_win32());
        }
        let dc = CreateCompatibleDC(Some(screen));
        let bitmap = CreateCompatibleBitmap(screen, size.cx, size.cy);
        ReleaseDC(None, screen);
        let key = COLORREF(0x00c0c0c0);
        let brush = CreateSolidBrush(key);
        let old = SelectObject(dc, bitmap.into());
        let rect = RECT {
            right: size.cx,
            bottom: size.cy,
            ..Default::default()
        };
        let result = if old.is_invalid() || FillRect(dc, &rect, brush) == 0 {
            Err(Error::from_win32())
        } else {
            DrawIconEx(dc, 0, 0, arrow, size.cx, size.cy, 0, None, DI_NORMAL).and_then(|_| {
                UpdateLayeredWindow(
                    hwnd,
                    None,
                    None,
                    Some(&size),
                    Some(dc),
                    Some(&POINT::default()),
                    key,
                    None,
                    ULW_COLORKEY,
                )
            })
        };
        SelectObject(dc, old);
        let _ = DeleteObject(brush.into());
        let _ = DeleteObject(bitmap.into());
        let _ = DeleteDC(dc);
        result.map(|_| hotspot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires Windows GDI; creates and destroys a hidden popup"]
    fn renders_the_arrow_without_showing_or_activating_the_window() {
        let (tx, rx) = mpsc::channel();
        drop(tx);
        // With the channel closed, follow exits before its first visibility update.
        thread::spawn(move || run(rx)).join().unwrap().unwrap();
    }

    #[test]
    fn hidden_only_with_hotspot_and_negative_monitor_coordinates() {
        let mut info = CURSORINFO {
            ptScreenPos: POINT { x: -20, y: 50 },
            ..Default::default()
        };
        let hotspot = POINT { x: 2, y: 3 };
        assert_eq!(target(&info, hotspot), Some((-22, 47)));
        for flags in [CURSOR_SHOWING, CURSOR_SUPPRESSED] {
            info.flags = flags;
            assert_eq!(target(&info, hotspot), None);
        }
    }

    #[test]
    fn disabled_or_idle_never_spawns_and_last_leave_stops_the_worker() {
        let mut cursor = SoftwareCursor::default();
        cursor.update(true);
        cursor.enter(1, false);
        cursor.enter(2, false);
        assert!(cursor.worker.is_none());
        let (tx, rx) = mpsc::channel();
        cursor.worker = Some(tx);
        cursor.leave(1);
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        cursor.leave(2);
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }
}
