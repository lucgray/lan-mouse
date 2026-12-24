use super::*;
use crate::listen::test_support::{PausedClipboardConn, listener_with_conn};
use std::sync::{Arc, atomic::Ordering};

/// Exercise the actual listen loop without moving the user's physical pointer.
#[tokio::test(flavor = "current_thread")]
async fn clipboard_wait_keeps_input_responsive_and_preserves_reply_order() {
    tokio::task::LocalSet::new().run_until(async {
        tokio::time::timeout(Duration::from_secs(5), async {
            let addr = "127.0.0.1:4242".parse().unwrap();
            let conn = Arc::new(PausedClipboardConn::default());
            let (listener, incoming) = listener_with_conn(addr, conn.clone());
            let (request_tx, request_rx) = channel();
            let (event_tx, mut event_rx) = channel();
            let (clipboard_tx, clipboard_rx) = tokio::sync::mpsc::channel(32);
            let (proxy_tx, mut proxy_rx) = channel();
            let (observed_tx, mut observed_rx) = channel();
            let (_proxy_event_tx, proxy_event_rx) = channel();
            let proxy_task = spawn_local(async move {
                while let Some(request) = proxy_rx.recv().await {
                    if matches!(request, ProxyRequest::Terminate) { break; }
                    assert!(observed_tx.send(request).is_ok());
                }
                CleanupState::Complete
            });
            let proxy = EmulationProxy {
                emulation_active: Rc::new(Cell::new(true)),
                exit_requested: Rc::new(Cell::new(false)),
                request_tx: proxy_tx,
                event_rx: proxy_event_rx,
                task: proxy_task,
                input_config: InputConfig { invert_scroll: false, mouse_sensitivity: 1.0 },
                config_updates: ConfigUpdates::default(),
            };
            let task = spawn_local(ListenTask {
                listener,
                emulation_proxy: proxy,
                request_rx,
                event_tx,
                clipboard_rx,
                client_manager: ClientManager::default(),
            }.run());
            let send_clipboard = |batch| {
                assert!(clipboard_tx.try_send(ClipboardRequest {
                    addr,
                    conn: Some(conn.clone()),
                    event: input_event::ClipboardEvent::Text(format!("copy {batch}")),
                    generation: batch,
                    cancellation: CancellationToken::new(),
                    session_cancellation: None,
                    outgoing: None,
                }).is_ok());
            };
            send_clipboard(1);
            conn.started.notified().await;
            send_clipboard(2);
            let motion = Event::Pointer(input_event::PointerEvent::Motion {
                time: 1, dx: 12.0, dy: -4.0,
            });
            assert!(incoming.send(ListenEvent::Msg {
                event: ProtoEvent::Input(motion.clone()), addr, conn: conn.clone(), budget: None, control: None,
            }).is_ok());
            assert!(matches!(observed_rx.recv().await, Some(ProxyRequest::Input(event, peer, ..)) if event == motion && peer == addr));
            // Returning to the sending computer must work while the first copy waits.
            assert!(request_tx.send(EmulationRequest::Release(addr, 0.25)).is_ok());
            let leave: ([u8; lan_mouse_proto::MAX_EVENT_SIZE], usize) = ProtoEvent::Leave(0, 0.25).into();
            while conn.sent.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
            assert_eq!(conn.sent.lock().unwrap()[0], leave.0[..leave.1]);
            assert_eq!(conn.starts.load(Ordering::SeqCst), 1, "second copy must not interleave");

            conn.permits.add_permits(1);
            assert!(matches!(event_rx.recv().await, Some(EmulationEvent::ClipboardSendCompleted(done)) if done.generation == 1 && done.result.is_ok()));
            conn.started.notified().await;
            conn.fail.store(true, Ordering::SeqCst);
            conn.permits.add_permits(1);
            assert!(matches!(event_rx.recv().await, Some(EmulationEvent::ClipboardSendCompleted(done)) if done.generation == 2 && done.result.is_err()));

            // Shutdown must cancel an in-flight send and discard queued copies.
            send_clipboard(3);
            conn.started.notified().await;
            send_clipboard(4);
            assert!(request_tx.send(EmulationRequest::Terminate).is_ok());
            task.await.unwrap();
            assert!(conn.closed.load(Ordering::SeqCst));
            assert_eq!(conn.starts.load(Ordering::SeqCst), 3);
        }).await.expect("input/control handling stalled behind clipboard transfer");
    }).await;
}

#[tokio::test]
async fn accept_sends_one_hello_and_does_not_echo_peer_hello() {
    tokio::task::LocalSet::new()
        .run_until(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let addr = "127.0.0.1:4242".parse().unwrap();
                let conn = Arc::new(PausedClipboardConn::default());
                let (listener, incoming) = listener_with_conn(addr, conn.clone());
                let mut emulation = Emulation::new(
                    Some(input_emulation::Backend::Dummy),
                    EmulationOptions::default(),
                    listener,
                    (false, 1.0),
                    ClientManager::default(),
                );
                assert!(
                    incoming
                        .send(ListenEvent::Accept {
                            addr,
                            fingerprint: "peer".into(),
                            conn: conn.clone(),
                            admission: None,
                        })
                        .is_ok()
                );
                while conn.sent.lock().unwrap().is_empty() {
                    tokio::task::yield_now().await;
                }
                let hello: ([u8; lan_mouse_proto::MAX_EVENT_SIZE], usize) = ProtoEvent::Hello {
                    commit: local_commit(),
                }
                .into();
                assert_eq!(conn.sent.lock().unwrap()[0], hello.0[..hello.1]);
                let commit = *b"12345678";
                // The per-peer FIFO makes Pong a fence for any unexpected Hello echoes.
                for event in [
                    ProtoEvent::Hello { commit },
                    ProtoEvent::Hello { commit },
                    ProtoEvent::Ping,
                ] {
                    assert!(
                        incoming
                            .send(ListenEvent::Msg {
                                event,
                                addr,
                                conn: conn.clone(),
                                budget: None,
                                control: None,
                            })
                            .is_ok()
                    );
                }
                for _ in 0..2 {
                    loop {
                        if let EmulationEvent::PeerHello {
                            commit: received, ..
                        } = emulation.event().await.unwrap()
                        {
                            assert_eq!(received, commit);
                            break;
                        }
                    }
                }
                while conn.sent.lock().unwrap().len() < 2 {
                    tokio::task::yield_now().await;
                }
                let sent = conn.sent.lock().unwrap().clone();
                assert_eq!(sent.len(), 2);
                assert!(matches!(
                    lan_mouse_proto::decode_event_frame(&sent[1]),
                    Ok(ProtoEvent::Pong(_))
                ));
                assert!(emulation.terminate().await);
            })
            .await
            .unwrap();
        })
        .await;
}

#[tokio::test]
async fn send_only_blocks_control_but_keeps_authorized_file_and_clipboard_access() {
    tokio::task::LocalSet::new()
        .run_until(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                let addr: SocketAddr = "127.0.0.1:4242".parse().unwrap();
                let clients = ClientManager::default();
                clients.set_config(
                    clients.add_client(),
                    lan_mouse_ipc::ClientConfig {
                        fix_ips: vec![addr.ip()],
                        send_only: true,
                        ..Default::default()
                    },
                );
                let (listener, conn) = crate::listen::authorized_control_test_listener(addr);
                let incoming = listener.test_sender();
                let auth = listener.authorization();
                let mut emulation = Emulation::new(
                    Some(input_emulation::Backend::Dummy),
                    EmulationOptions::default(),
                    listener,
                    (false, 1.0),
                    clients,
                );
                let file_conn = emulation.file_connection(addr).await.unwrap().unwrap();
                assert!(Arc::ptr_eq(&file_conn, &conn));
                let text = input_event::ClipboardEvent::Text("share".into());
                for event in [
                    ProtoEvent::Enter(Position::Left, 0.5),
                    ProtoEvent::Input(Event::Clipboard(text.clone())),
                ] {
                    assert!(
                        incoming
                            .send(ListenEvent::Msg {
                                addr,
                                event,
                                conn: conn.clone(),
                                budget: None,
                                control: None,
                            })
                            .is_ok()
                    );
                }
                loop {
                    match emulation.event().await.unwrap() {
                        EmulationEvent::EmulationEnabled { .. } => continue,
                        EmulationEvent::ClipboardReceived { event, .. } => {
                            assert_eq!(event, text);
                            break;
                        }
                        _ => panic!("send-only input should not reach the service"),
                    }
                }
                let packet = crate::listen::test_support::file_offer_packet();
                let offer = crate::file_transfer::Offer::decode(&packet).unwrap();
                assert!(incoming.send(ListenEvent::FileOffer(offer, addr)).is_ok());
                loop {
                    match emulation.event().await.unwrap() {
                        EmulationEvent::EmulationEnabled { .. } => continue,
                        EmulationEvent::FileOffer(offer, peer) => {
                            assert_eq!(peer, addr);
                            assert_eq!(offer.encode(), packet);
                            break;
                        }
                        _ => panic!("expected the file offer to reach the service"),
                    }
                }
                auth.token(addr, &conn).unwrap().cancel();
                assert!(emulation.file_connection(addr).await.unwrap().is_none());
                assert!(emulation.terminate().await);
            })
            .await
            .unwrap();
        })
        .await;
}
