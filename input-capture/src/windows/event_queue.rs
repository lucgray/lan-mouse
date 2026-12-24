//! The shared hook queue coalesces under load. Windows also merges short
//! bursts already waiting for delivery, without waiting for another sample.

use input_event::{Event, PointerEvent};
use std::task::{Context, Poll};

use crate::hook_queue::{self, HookReceiver, HookSender};
use crate::{CaptureError, CaptureEvent, Position};

type Item = (Position, CaptureEvent);

// Cover the unmerged prefix of hook_queue without starving other futures.
const MAX_MOTION_BATCH: usize = 32;

pub(super) struct Receiver {
    queue: HookReceiver,
    next: Option<Item>,
}

pub(super) fn channel() -> (HookSender, Receiver) {
    let (sender, queue) = hook_queue::channel();
    (sender, Receiver { queue, next: None })
}

impl Receiver {
    pub(super) fn failed(&self) -> bool {
        self.queue.failed()
    }

    pub(super) fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Item, CaptureError>>> {
        let mut item = match self.next.take() {
            Some(item) if !self.failed() => item,
            _ => match self.queue.poll_recv(cx) {
                Poll::Ready(Some(Ok(item))) => item,
                other => return other,
            },
        };
        if matches!(
            item.1,
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { .. }))
        ) {
            for _ in 1..MAX_MOTION_BATCH {
                match self.queue.poll_recv(cx) {
                    Poll::Ready(Some(Ok(next))) => {
                        if !merge_motion(&mut item, &next) {
                            self.next = Some(next);
                            break;
                        }
                    }
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Pending | Poll::Ready(None) => break,
                }
            }
        }
        Poll::Ready(Some(Ok(item)))
    }
}

fn merge_motion(last: &mut Item, next: &Item) -> bool {
    if last.0 != next.0 {
        return false;
    }
    match (&mut last.1, &next.1) {
        (
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { time, dx, dy })),
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion {
                time: next_time,
                dx: next_dx,
                dy: next_dy,
            })),
        ) => {
            *time = *next_time;
            *dx += next_dx;
            *dy += next_dy;
            true
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::task::{ArcWake, noop_waker_ref, waker};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn receive(rx: &mut Receiver) -> Item {
        let mut cx = Context::from_waker(noop_waker_ref());
        let Poll::Ready(Some(Ok(item))) = rx.poll_recv(&mut cx) else {
            panic!("expected a ready input event");
        };
        item
    }

    fn motion(dx: f64, dy: f64) -> CaptureEvent {
        CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { time: 0, dx, dy }))
    }

    fn delta(item: Item) -> (f64, f64) {
        match item.1 {
            CaptureEvent::Input(Event::Pointer(PointerEvent::Motion { dx, dy, .. })) => (dx, dy),
            _ => panic!("expected motion"),
        }
    }

    #[test]
    fn stalled_consumer_retains_final_motion_without_another_input() {
        let (tx, mut rx) = channel();
        tx.send(Position::Right, CaptureEvent::Begin(0.25)).unwrap();
        for _ in 0..100_000 {
            tx.send(Position::Right, motion(1., -0.5)).unwrap();
        }
        assert!(matches!(receive(&mut rx).1, CaptureEvent::Begin(0.25)));
        assert_eq!(delta(receive(&mut rx)), (100_000., -50_000.));
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(rx.poll_recv(&mut cx).is_pending());
    }

    #[test]
    fn motion_does_not_cross_buttons_or_capture_boundaries() {
        let (tx, mut rx) = channel();
        tx.send(Position::Right, motion(1., 1.)).unwrap();
        tx.send(Position::Right, motion(2., 3.)).unwrap();
        tx.send(
            Position::Right,
            CaptureEvent::Input(Event::Pointer(PointerEvent::Button {
                time: 0,
                button: input_event::BTN_LEFT,
                state: 1,
            })),
        )
        .unwrap();
        tx.send(Position::Right, motion(-1., 2.)).unwrap();
        tx.send(Position::Right, CaptureEvent::End).unwrap();
        tx.send(Position::Right, motion(8., 9.)).unwrap();
        assert_eq!(delta(receive(&mut rx)), (3., 4.));
        assert!(matches!(
            receive(&mut rx).1,
            CaptureEvent::Input(Event::Pointer(PointerEvent::Button { .. }))
        ));
        assert_eq!(delta(receive(&mut rx)), (-1., 2.));
        assert!(matches!(receive(&mut rx).1, CaptureEvent::End));
        assert_eq!(delta(receive(&mut rx)), (8., 9.));
    }

    #[test]
    fn motion_for_different_edges_is_not_merged() {
        let (tx, mut rx) = channel();
        tx.send(Position::Right, motion(1., 0.)).unwrap();
        tx.send(Position::Left, motion(2., 0.)).unwrap();
        assert_eq!(delta(receive(&mut rx)), (1., 0.));
        assert_eq!(delta(receive(&mut rx)), (2., 0.));
    }

    #[test]
    fn overload_invalidates_lookahead_before_delivery() {
        let (tx, mut rx) = channel();
        tx.send(Position::Right, motion(1., 0.)).unwrap();
        tx.send(Position::Right, CaptureEvent::End).unwrap();
        assert_eq!(delta(receive(&mut rx)), (1., 0.));
        assert!(rx.next.is_some());
        while tx.send(Position::Right, CaptureEvent::Begin(0.5)).is_ok() {}
        let mut cx = Context::from_waker(noop_waker_ref());
        assert!(matches!(
            rx.poll_recv(&mut cx),
            Poll::Ready(Some(Err(CaptureError::HookQueueOverloaded)))
        ));
        assert!(matches!(rx.poll_recv(&mut cx), Poll::Ready(None)));
    }

    #[derive(Default)]
    struct WakeCount(AtomicUsize);
    impl ArcWake for WakeCount {
        fn wake_by_ref(this: &Arc<Self>) {
            this.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn enqueue_and_sender_close_wake_idle_consumer() {
        let (tx, mut rx) = channel();
        let count = Arc::new(WakeCount::default());
        let w = waker(count.clone());
        let mut cx = Context::from_waker(&w);
        assert!(rx.poll_recv(&mut cx).is_pending());
        tx.send(Position::Right, motion(1., 2.)).unwrap();
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(rx.poll_recv(&mut cx).is_ready());
        assert!(rx.poll_recv(&mut cx).is_pending());
        drop(tx);
        assert_eq!(count.0.load(Ordering::Relaxed), 2);
        assert!(matches!(rx.poll_recv(&mut cx), Poll::Ready(None)));
    }
}
