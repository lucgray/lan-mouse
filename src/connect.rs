use crate::client::ClientManager;
use crate::config::local_commit;
use lan_mouse_ipc::{ClientHandle, DEFAULT_PORT};
use lan_mouse_proto::{MAX_EVENT_SIZE, ProtoEvent};
use local_channel::mpsc::{Receiver, Sender, channel};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    io,
    net::SocketAddr,
    rc::Rc,
    sync::{Arc, Weak},
    time::Duration,
};
use thiserror::Error;
use tokio::{
    net::UdpSocket,
    sync::Mutex,
    task::{JoinSet, spawn_local},
};
use tokio_util::sync::CancellationToken;
use webrtc_dtls::{
    config::{Config, ExtendedMasterSecretType},
    conn::DTLSConn,
    crypto::Certificate,
};
use webrtc_util::Conn;

#[derive(Debug, Error)]
pub(crate) enum LanMouseConnectionError {
    #[error(transparent)]
    Bind(#[from] io::Error),
    #[error(transparent)]
    Dtls(#[from] webrtc_dtls::Error),
    #[error(transparent)]
    Webrtc(#[from] webrtc_util::Error),
    #[error("not connected")]
    NotConnected,
    #[error("emulation is disabled on the target device")]
    TargetEmulationDisabled,
    #[error("Connection timed out")]
    Timeout,
    #[error("incomplete input send: {sent} of {expected} bytes")]
    Incomplete { sent: usize, expected: usize },
    #[error("clipboard send is busy; copy again")]
    ClipboardBusy,
}

const INPUT_SEND_TIMEOUT: Duration = Duration::from_millis(250);

pub(crate) const DEFAULT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

const PENDING_TTL: Duration = Duration::from_secs(30);
const PENDING_MAX_BYTES: usize = 512 * 1024 * 1024;
pub(crate) const CLIPBOARD_SEND_BURST: usize = 64;
pub(crate) const CLIPBOARD_BURST_PAUSE: Duration = Duration::from_millis(8);

struct PendingTransfer {
    conn: Weak<dyn Conn + Send + Sync>,
    encoded: Vec<u8>,
    touched: tokio::time::Instant,
}

// ClipboardJobs runs on tokio::spawn, readers on the LocalSet. A thread-local
// cache would lose retransmits when a send moves to another worker. Keep the
// Weak identity too: a transfer id alone is not authority to read a payload.
#[derive(Default)]
struct PendingTransfers {
    entries: HashMap<(usize, u32), PendingTransfer>,
    bytes: usize,
    cleanup: Option<tokio::task::JoinHandle<()>>,
}

static PENDING: std::sync::LazyLock<std::sync::Mutex<PendingTransfers>> =
    std::sync::LazyLock::new(Default::default);

fn transfer_key(conn: &Connection, id: u32) -> (usize, u32) {
    (Arc::as_ptr(conn).cast::<()>() as usize, id)
}

impl PendingTransfers {
    fn remove(&mut self, key: (usize, u32)) {
        if let Some(old) = self.entries.remove(&key) {
            self.bytes -= old.encoded.len();
        }
    }

    fn expire(&mut self) -> Option<tokio::time::Instant> {
        let mut deadline = None;
        self.entries.retain(|_, entry| {
            if entry.touched.elapsed() >= PENDING_TTL || entry.conn.strong_count() == 0 {
                self.bytes -= entry.encoded.len();
                return false;
            }
            let expires = entry.touched + PENDING_TTL;
            deadline = Some(expires.min(deadline.unwrap_or(expires)));
            true
        });
        deadline
    }

    fn resends(&mut self, conn: &Connection, id: u32, seqs: &[u32]) -> Vec<Vec<u8>> {
        let key = transfer_key(conn, id);
        let Some(entry) = self.entries.get_mut(&key) else {
            return Vec::new();
        };
        if entry.touched.elapsed() >= PENDING_TTL {
            self.remove(key);
            return Vec::new();
        }
        let datagrams: Vec<_> = seqs
            .iter()
            .filter_map(|&seq| lan_mouse_proto::clipboard_fragment_at(&entry.encoded, id, seq))
            .collect();
        if !datagrams.is_empty() {
            entry.touched = tokio::time::Instant::now();
        }
        datagrams
    }
}

fn pending_store(conn: &Connection, encoded: Vec<u8>, id: u32) {
    let mut pending = PENDING.lock().expect("clipboard retransmit cache");
    let key = transfer_key(conn, id);
    pending.remove(key);
    while pending.bytes + encoded.len() > PENDING_MAX_BYTES {
        let Some(oldest) = pending
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.touched)
            .map(|(&key, _)| key)
        else {
            return;
        };
        pending.remove(oldest);
    }
    pending.bytes += encoded.len();
    pending.entries.insert(
        key,
        PendingTransfer {
            conn: Arc::downgrade(conn),
            encoded,
            touched: tokio::time::Instant::now(),
        },
    );
    if pending
        .cleanup
        .as_ref()
        .is_none_or(|task| task.is_finished())
    {
        pending.cleanup = Some(tokio::spawn(async {
            loop {
                let deadline = {
                    let mut pending = PENDING.lock().expect("clipboard retransmit cache");
                    let Some(deadline) = pending.expire() else {
                        pending.cleanup = None;
                        return;
                    };
                    deadline
                };
                tokio::time::sleep_until(deadline).await;
            }
        }));
    }
}

async fn send_datagram(
    conn: &Connection,
    bytes: &[u8],
) -> Result<(), crate::listen::ClipboardSendError> {
    // Time out stalled writes, not the pacing pauses of a progressing transfer.
    let sent = tokio::time::timeout(Duration::from_secs(2), conn.send(bytes))
        .await
        .map_err(|_| crate::listen::ClipboardSendError::Timeout)??;
    if sent != bytes.len() {
        return Err(crate::listen::ClipboardSendError::Incomplete {
            sent,
            expected: bytes.len(),
        });
    }
    Ok(())
}

pub(crate) async fn send_clipboard_datagrams(
    conn: &Connection,
    encoded: Vec<u8>,
) -> Result<(), crate::listen::ClipboardSendError> {
    use lan_mouse_proto::{CLIPBOARD_FRAGMENT_HEADER, CLIPBOARD_FRAGMENT_PAYLOAD};
    if encoded.len() <= CLIPBOARD_FRAGMENT_PAYLOAD + CLIPBOARD_FRAGMENT_HEADER {
        return send_datagram(conn, &encoded).await;
    }
    let id = lan_mouse_proto::transfer_id(&encoded);
    let count = encoded.len().div_ceil(CLIPBOARD_FRAGMENT_PAYLOAD);
    for seq in 0..count {
        let packet = lan_mouse_proto::clipboard_fragment_at(&encoded, id, seq as u32)
            .expect("sequence below fragment count");
        send_datagram(conn, &packet).await?;
        if (seq + 1) % CLIPBOARD_SEND_BURST == 0 && seq + 1 < count {
            tokio::time::sleep(CLIPBOARD_BURST_PAUSE).await;
        }
    }
    pending_store(conn, encoded, id);
    Ok(())
}

/// Both DTLS directions receive clipboard traffic. Keep retry writes out of
/// the input receive path and cancel them when this session's reader exits.
pub(crate) struct ClipboardReader {
    pub maintenance: tokio::time::Interval,
    fragments: lan_mouse_proto::ClipboardReassembler,
    last_reported: u64,
    writes: JoinSet<()>,
}

impl ClipboardReader {
    pub fn new() -> Self {
        let period = Duration::from_millis(500);
        let mut maintenance =
            tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        maintenance.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            maintenance,
            fragments: lan_mouse_proto::ClipboardReassembler::new(),
            last_reported: 0,
            writes: JoinSet::new(),
        }
    }

    fn queue(&mut self, conn: &Connection, addr: SocketAddr, packets: Vec<Vec<u8>>) {
        while let Some(result) = self.writes.try_join_next() {
            if let Err(error) = result {
                log::warn!("clipboard retry task for {addr} failed: {error}");
            }
        }
        // The peer will request any still-missing fragments on its next tick.
        if packets.is_empty() || self.writes.len() >= 20 {
            return;
        }
        let conn = conn.clone();
        self.writes.spawn(async move {
            let send = async {
                for packet in packets {
                    send_datagram(&conn, &packet).await?;
                }
                Ok::<_, crate::listen::ClipboardSendError>(())
            };
            match tokio::time::timeout(Duration::from_secs(1), send).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => log::warn!("clipboard retry to {addr} failed: {error}"),
                Err(_) => log::warn!("clipboard retry to {addr} timed out"),
            }
        });
    }

    pub fn maintain(&mut self, conn: &Connection, addr: SocketAddr) -> bool {
        use lan_mouse_proto::{FRAGMENT_REQUEST_MAX_SEQS, encode_fragment_request};
        if self.fragments.stalled() {
            log::warn!("clipboard transfer from {addr} stalled");
            self.fragments.reset();
            self.last_reported = 0;
            return true;
        }
        if self.fragments.wants_request() {
            let id = self.fragments.transfer_id();
            let missing = self.fragments.missing_seqs(FRAGMENT_REQUEST_MAX_SEQS * 20);
            let requests = missing
                .chunks(FRAGMENT_REQUEST_MAX_SEQS)
                .map(|chunk| encode_fragment_request(id, chunk))
                .collect();
            self.queue(conn, addr, requests);
        }
        false
    }

    pub fn decode(
        &mut self,
        conn: &Connection,
        addr: SocketAddr,
        packet: &[u8],
        mut progress: impl FnMut(u64, u64),
    ) -> Option<ProtoEvent> {
        use lan_mouse_proto::{
            FRAGMENT_REQUEST_MAX_SEQS, decode_clipboard_event, decode_event_frame,
            decode_fragment_request, is_clipboard_fragment_request_type,
            is_clipboard_fragment_type,
        };
        let kind = *packet.first()?;
        if is_clipboard_fragment_request_type(kind) {
            if let Some((id, seqs)) = decode_fragment_request(packet) {
                if seqs.len() <= FRAGMENT_REQUEST_MAX_SEQS {
                    let packets = PENDING
                        .lock()
                        .expect("clipboard retransmit cache")
                        .resends(conn, id, &seqs);
                    self.queue(conn, addr, packets);
                }
            }
            return None;
        }
        let result = if is_clipboard_fragment_type(kind) {
            match self.fragments.push(packet) {
                Ok(Some(encoded)) => {
                    self.last_reported = 0;
                    progress(encoded.len() as u64, encoded.len() as u64);
                    decode_clipboard_event(&encoded)
                }
                Ok(None) => {
                    if let Some((received, total)) = self.fragments.progress() {
                        if received < self.last_reported {
                            self.last_reported = 0;
                        }
                        if received - self.last_reported >= (total / 100).max(1) {
                            self.last_reported = received;
                            progress(received, total);
                        }
                    }
                    return None;
                }
                Err(error) => Err(error),
            }
        } else {
            decode_event_frame(packet)
        };
        match result {
            Ok(event) => Some(event),
            Err(error) => {
                log::debug!("ignoring undecodable event from {addr}: {error}");
                None
            }
        }
    }
}

/// bind a socket matching the target's address family — an IPv4-bound
/// socket can't send to an IPv6 peer ("address family not supported")
fn bind_addr_for(addr: SocketAddr) -> SocketAddr {
    if addr.is_ipv6() {
        "[::]:0".parse().expect("invalid ip")
    } else {
        "0.0.0.0:0".parse().expect("invalid ip")
    }
}

async fn connect(
    addr: SocketAddr,
    cert: Certificate,
) -> Result<(Arc<dyn Conn + Sync + Send>, SocketAddr), (SocketAddr, LanMouseConnectionError)> {
    log::info!("connecting to {addr} ...");
    let bind_addr = bind_addr_for(addr);
    let conn = Arc::new(
        UdpSocket::bind(bind_addr)
            .await
            .map_err(|e| (addr, e.into()))?,
    );
    conn.connect(addr).await.map_err(|e| (addr, e.into()))?;
    let config = Config {
        certificates: vec![cert],
        server_name: "ignored".to_owned(),
        insecure_skip_verify: true,
        extended_master_secret: ExtendedMasterSecretType::Require,
        ..Default::default()
    };
    let timeout = tokio::time::sleep(DEFAULT_CONNECTION_TIMEOUT);
    tokio::select! {
        _ = timeout => Err((addr, LanMouseConnectionError::Timeout)),
        result = DTLSConn::new(conn, config, true, None) => match result {
            Ok(dtls_conn) => Ok((Arc::new(dtls_conn), addr)),
            Err(e) => Err((addr, e.into())),
        }
    }
}

async fn connect_any(
    addrs: &[SocketAddr],
    cert: Certificate,
) -> Result<(Arc<dyn Conn + Send + Sync>, SocketAddr), LanMouseConnectionError> {
    let mut joinset = JoinSet::new();
    for &addr in addrs {
        joinset.spawn_local(connect(addr, cert.clone()));
    }
    let mut failure = LanMouseConnectionError::NotConnected;
    loop {
        match joinset.join_next().await {
            None => return Err(failure),
            Some(r) => match r {
                Err(e) => log::warn!("connection attempt task failed: {e}"),
                Ok(Ok(conn)) => return Ok(conn),
                Ok(Err((a, e))) => {
                    log::warn!("failed to connect to {a}: `{e}`");
                    // Preserve the timeout for Service's asymmetric-link diagnostic
                    // even if another address family failed differently.
                    if !matches!(failure, LanMouseConnectionError::Timeout) {
                        failure = e;
                    }
                }
            },
        };
    }
}

#[derive(Clone)]
pub(crate) struct CleanupTarget {
    target: Target,
    addr: SocketAddr,
    conn: Connection,
}

type Connection = Arc<dyn Conn + Send + Sync>;
type Connections = Mutex<HashMap<ClientHandle, (SocketAddr, Connection)>>;
type PeerIdentities = HashMap<ClientHandle, (Weak<dyn Conn + Send + Sync>, String)>;
type ClosedTargets = HashMap<ClientHandle, (u64, Weak<dyn Conn + Send + Sync>)>;

#[derive(Clone, Default)]
struct ClosedConnections {
    pending: Rc<RefCell<ClosedTargets>>,
    ready: Rc<tokio::sync::Notify>,
}

impl ClosedConnections {
    fn publish(&self, clients: &ClientManager, handle: ClientHandle, conn: &Connection) {
        let mut pending = self.pending.borrow_mut();
        // One notice per configured target; deleting targets cannot grow this map.
        pending.retain(|handle, _| clients.target_revision(*handle).is_some());
        if let Some(revision) = clients.target_revision(handle) {
            pending.insert(handle, (revision, Arc::downgrade(conn)));
            self.ready.notify_one();
        }
    }
}

type Attempts = Mutex<HashMap<ClientHandle, (u64, Rc<()>)>>;

async fn close_connection(conn: &Connection) {
    match tokio::time::timeout(Duration::from_secs(1), conn.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => log::debug!("connection cleanup failed: {error}"),
        Err(_) => log::warn!("connection cleanup exceeded one second"),
    }
}

#[derive(Clone)]
struct Target {
    handle: ClientHandle,
    revision: u64,
    cancellation: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct LanMouseConnectionSender {
    cert: Certificate,
    client_manager: ClientManager,
    conns: Rc<Connections>,
    connecting: Rc<Attempts>,
    recv_tx: ReceiveChannels,
    peer_identities: Rc<RefCell<PeerIdentities>>,
    clipboard_ready: Arc<tokio::sync::Notify>,
    closed: ClosedConnections,
}

pub(crate) enum IncomingEvent {
    Event(ProtoEvent),
    FileOffer(crate::file_transfer::Offer, SocketAddr),
    ClipboardProgress { received: u64, total: u64 },
    ConnectFailed(LanMouseConnectionError),
    Connected,
}

struct QueuedEvent {
    handle: ClientHandle,
    revision: u64,
    session: Option<(SocketAddr, Connection)>,
    event: IncomingEvent,
}

#[derive(Clone)]
struct ReceiveChannels {
    events: Sender<QueuedEvent>,
    clipboard: tokio::sync::watch::Sender<Option<ReceivedEvent>>,
    clipboard_enabled: Arc<std::sync::atomic::AtomicBool>,
    closed: ClosedConnections,
}

impl ReceiveChannels {
    fn enqueue(
        &self,
        handle: ClientHandle,
        revision: u64,
        session: Option<(SocketAddr, Connection)>,
        event: IncomingEvent,
    ) {
        if self
            .events
            .send(QueuedEvent {
                handle,
                revision,
                session,
                event,
            })
            .is_err()
        {
            log::debug!("capture stopped receiving events for client {handle}");
        }
    }

    fn publish(&self, received: ReceivedEvent) {
        if matches!(
            received.event,
            ProtoEvent::Input(input_event::Event::Clipboard(_))
        ) {
            if self
                .clipboard_enabled
                .load(std::sync::atomic::Ordering::Acquire)
            {
                self.clipboard.send_replace(Some(received));
            }
        } else {
            self.enqueue(
                received.handle,
                received.revision,
                Some((received.addr, received.conn)),
                IncomingEvent::Event(received.event),
            );
        }
    }
}

pub(crate) struct ReceivedEvent {
    pub handle: ClientHandle,
    pub revision: u64,
    pub addr: SocketAddr,
    pub conn: Connection,
    pub event: ProtoEvent,
}

pub(crate) struct LanMouseConnection {
    sender: LanMouseConnectionSender,
    recv_rx: Receiver<QueuedEvent>,
}

impl LanMouseConnection {
    pub(crate) fn new(cert: Certificate, client_manager: ClientManager) -> Self {
        let (events, recv_rx) = channel();
        let (clipboard, _) = tokio::sync::watch::channel(None);
        let closed = ClosedConnections::default();
        let recv_tx = ReceiveChannels {
            events,
            clipboard,
            clipboard_enabled: Default::default(),
            closed: closed.clone(),
        };
        let sender = LanMouseConnectionSender {
            cert,
            client_manager,
            conns: Default::default(),
            connecting: Default::default(),
            recv_tx,
            peer_identities: Default::default(),
            clipboard_ready: Default::default(),
            closed,
        };
        Self { sender, recv_rx }
    }

    pub(crate) fn sender(&self) -> LanMouseConnectionSender {
        self.sender.clone()
    }

    pub(crate) async fn recv_incoming(&mut self) -> (ClientHandle, IncomingEvent) {
        loop {
            let QueuedEvent {
                handle,
                revision,
                session,
                event,
            } = self
                .recv_rx
                .recv()
                .await
                .expect("sender owned by connection");
            let clients = &self.sender.client_manager;
            if !clients.target_is_current(handle, revision) {
                continue;
            }
            // Allow the final already-accepted Leave from a closed current session;
            // a target revision or replacement identity still rejects old controls.
            if let Some((addr, conn)) = session {
                if self.sender.clipboard_peer(handle, &conn).is_none()
                    || (clients.active_addr(handle) != Some(addr)
                        && !matches!(event, IncomingEvent::Event(ProtoEvent::Leave(..))))
                {
                    continue;
                }
            } else if clients.active_addr(handle).is_some() {
                // A later attempt succeeded before capture drained the failure.
                continue;
            }
            return (handle, event);
        }
    }

    pub(crate) fn disconnect_signal(&self) -> Rc<tokio::sync::Notify> {
        self.sender.closed.ready.clone()
    }

    pub(crate) fn take_disconnected(&self) -> Vec<ClientHandle> {
        let pending = std::mem::take(&mut *self.sender.closed.pending.borrow_mut());
        let identities = self.sender.peer_identities.borrow();
        pending
            .into_iter()
            .filter_map(|(handle, (revision, conn))| {
                (self
                    .sender
                    .client_manager
                    .target_is_current(handle, revision)
                    && match identities.get(&handle) {
                        Some((current, _)) => current.ptr_eq(&conn),
                        // Another handshake may have pruned dead Weak identities.
                        // Without a replacement transport the close is still valid.
                        None => self.sender.client_manager.active_addr(handle).is_none(),
                    })
                .then_some(handle)
            })
            .collect()
    }

    /// Abort the capture generation saved before awaiting native cleanup.
    pub(crate) fn abort_capture(
        &self,
        handle: ClientHandle,
        revision: u64,
        cleanup: Option<&CleanupTarget>,
    ) {
        if let Some(cleanup) = cleanup {
            self.abort_cleanup(cleanup);
        } else {
            self.abort_capture_at_revision(handle, revision);
        }
    }

    pub(crate) fn capture_revision(&self, handle: ClientHandle) -> Option<u64> {
        self.sender.client_manager.target_revision(handle)
    }

    pub(crate) fn abort_capture_at_revision(&self, handle: ClientHandle, revision: u64) {
        if let Ok(current) = self.sender.conns.try_lock() {
            if self.sender.client_manager.target_revision(handle) != Some(revision) {
                return;
            }
            let connection = current.get(&handle).cloned();
            self.sender.client_manager.invalidate_target(handle);
            drop(current);
            if let Some((addr, conn)) = connection {
                self.sender.queue_disconnect(handle, addr, conn);
            }
        } else {
            let sender = self.sender.clone();
            spawn_local(async move {
                let current = sender.conns.lock().await;
                if sender.client_manager.target_revision(handle) != Some(revision) {
                    return;
                }
                let connection = current.get(&handle).cloned();
                sender.client_manager.invalidate_target(handle);
                drop(current);
                if let Some((addr, conn)) = connection {
                    disconnect(
                        &sender.client_manager,
                        handle,
                        addr,
                        &conn,
                        &sender.conns,
                        &sender.closed,
                    )
                    .await;
                }
            });
        }
    }

    /// Abort only the transport captured before a native release started.
    pub(crate) fn abort_cleanup(&self, cleanup: &CleanupTarget) {
        if let Ok(current) = self.sender.conns.try_lock() {
            if current
                .get(&cleanup.target.handle)
                .is_some_and(|(_, conn)| Arc::ptr_eq(conn, &cleanup.conn))
                && self
                    .sender
                    .client_manager
                    .target_is_current(cleanup.target.handle, cleanup.target.revision)
            {
                self.sender
                    .client_manager
                    .invalidate_target(cleanup.target.handle);
            }
            drop(current);
            self.sender
                .queue_disconnect(cleanup.target.handle, cleanup.addr, cleanup.conn.clone());
        } else {
            let sender = self.sender.clone();
            let cleanup = cleanup.clone();
            spawn_local(async move {
                let current = sender.conns.lock().await;
                if current
                    .get(&cleanup.target.handle)
                    .is_some_and(|(_, conn)| Arc::ptr_eq(conn, &cleanup.conn))
                    && sender
                        .client_manager
                        .target_is_current(cleanup.target.handle, cleanup.target.revision)
                {
                    sender
                        .client_manager
                        .invalidate_target(cleanup.target.handle);
                }
                drop(current);
                disconnect(
                    &sender.client_manager,
                    cleanup.target.handle,
                    cleanup.addr,
                    &cleanup.conn,
                    &sender.conns,
                    &sender.closed,
                )
                .await;
            });
        }
    }

    pub(crate) fn prepare_cleanup(&self, handle: ClientHandle) -> Option<CleanupTarget> {
        let target = self.sender.target(handle)?;
        let addr = self.sender.client_manager.active_addr(handle)?;
        let table = self.sender.conns.try_lock().ok()?;
        let (_, conn) = table.get(&handle).filter(|(current, _)| *current == addr)?;
        Some(CleanupTarget {
            target,
            addr,
            conn: conn.clone(),
        })
    }

    pub(crate) async fn send_cleanup(
        &self,
        cleanup: CleanupTarget,
        events: Vec<ProtoEvent>,
    ) -> Result<(), LanMouseConnectionError> {
        let deadline = tokio::time::Instant::now() + INPUT_SEND_TIMEOUT;
        for event in events {
            if !self
                .sender
                .client_manager
                .target_is_current(cleanup.target.handle, cleanup.target.revision)
                || !self.sender.conns.try_lock().ok().is_some_and(|table| {
                    table
                        .get(&cleanup.target.handle)
                        .is_some_and(|(_, conn)| Arc::ptr_eq(conn, &cleanup.conn))
                })
            {
                return Err(LanMouseConnectionError::NotConnected);
            }
            let (bytes, len): ([u8; MAX_EVENT_SIZE], usize) = event.into();
            let result = tokio::select! {
                _ = cleanup.target.cancellation.cancelled() => Err(LanMouseConnectionError::NotConnected),
                result = tokio::time::timeout_at(deadline, cleanup.conn.send(&bytes[..len])) => match result {
                    Ok(Ok(sent)) if sent == len => Ok(()),
                    Ok(Ok(sent)) => Err(LanMouseConnectionError::Incomplete { sent, expected: len }),
                    Ok(Err(error)) => Err(error.into()),
                    Err(_) => Err(LanMouseConnectionError::Timeout),
                }
            };
            if let Err(error) = result {
                self.sender
                    .queue_disconnect(cleanup.target.handle, cleanup.addr, cleanup.conn);
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) async fn send(
        &self,
        event: ProtoEvent,
        handle: ClientHandle,
    ) -> Result<(), LanMouseConnectionError> {
        self.sender.send(event, handle).await
    }
}

impl Drop for LanMouseConnection {
    fn drop(&mut self) {
        self.sender.client_manager.cancel_targets();
    }
}

impl LanMouseConnectionSender {
    pub(crate) fn clipboard_events(&self) -> tokio::sync::watch::Receiver<Option<ReceivedEvent>> {
        self.recv_tx.clipboard.subscribe()
    }

    pub(crate) fn set_clipboard_receiving(&self, enabled: bool) {
        self.recv_tx
            .clipboard_enabled
            .store(enabled, std::sync::atomic::Ordering::Release);
        if !enabled {
            self.recv_tx.clipboard.send_replace(None);
        }
    }

    pub(crate) fn take_received_clipboard(&self) -> Option<ReceivedEvent> {
        let mut event = None;
        // The sole Service consumer has already observed the change. Take the
        // payload without another notification or retaining a closed-session Arc.
        self.recv_tx.clipboard.send_if_modified(|pending| {
            event = pending.take();
            false
        });
        event
    }

    pub(crate) fn clipboard_ready_signal(&self) -> Arc<tokio::sync::Notify> {
        self.clipboard_ready.clone()
    }

    pub(crate) fn clipboard_peer(&self, handle: ClientHandle, conn: &Connection) -> Option<String> {
        self.peer_identities
            .borrow()
            .get(&handle)
            .filter(|(identity, _)| {
                identity
                    .upgrade()
                    .is_some_and(|current| Arc::ptr_eq(&current, conn))
            })
            .map(|(_, peer)| peer.clone())
    }

    pub(crate) fn clipboard_known_peers(&self) -> std::collections::HashSet<String> {
        let identities = self.peer_identities.borrow();
        self.client_manager
            .active_clients()
            .into_iter()
            .filter_map(|handle| {
                self.target(handle)?;
                self.client_manager.active_addr(handle)?;
                identities
                    .get(&handle)
                    .filter(|(conn, _)| conn.strong_count() != 0)
                    .map(|(_, peer)| peer.clone())
            })
            .collect()
    }

    pub(crate) async fn file_connection(
        &self,
        handle: ClientHandle,
    ) -> Option<(Connection, SocketAddr)> {
        let (conn, _) = self.clipboard_current(handle).ok()?;
        Some((conn, self.client_manager.active_addr(handle)?))
    }

    pub(crate) fn clipboard_current(
        &self,
        handle: ClientHandle,
    ) -> Result<(Connection, String), LanMouseConnectionError> {
        let target = self
            .target(handle)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let addr = self
            .client_manager
            .active_addr(handle)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let table = self
            .conns
            .try_lock()
            .map_err(|_| LanMouseConnectionError::ClipboardBusy)?;
        let (_, conn) = table
            .get(&target.handle)
            .filter(|(current, _)| *current == addr)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let peer = self
            .clipboard_peer(handle, conn)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        Ok((conn.clone(), peer))
    }

    pub(crate) fn clipboard_session_is_current(
        &self,
        handle: ClientHandle,
        revision: u64,
        addr: SocketAddr,
        conn: &Connection,
    ) -> bool {
        self.client_manager.target_is_current(handle, revision)
            && self.client_manager.active_addr(handle) == Some(addr)
            && self.clipboard_peer(handle, conn).is_some()
    }

    fn target(&self, handle: ClientHandle) -> Option<Target> {
        let revision = self.client_manager.target_revision(handle)?;
        let cancellation = self.client_manager.target_token(handle)?;
        self.client_manager
            .target_is_current(handle, revision)
            .then_some(Target {
                handle,
                revision,
                cancellation,
            })
    }

    pub(crate) async fn terminate(&self) {
        self.client_manager.cancel_targets();
        let connections: Vec<_> = self
            .conns
            .lock()
            .await
            .drain()
            .map(|(_, (_, conn))| conn)
            .collect();
        for conn in connections {
            close_connection(&conn).await;
        }
    }

    fn queue_disconnect(&self, handle: ClientHandle, addr: SocketAddr, conn: Connection) {
        if let Ok(mut current) = self.conns.try_lock() {
            if current
                .get(&handle)
                .is_some_and(|(_, old)| Arc::ptr_eq(old, &conn))
            {
                current.remove(&handle);
                self.closed.publish(&self.client_manager, handle, &conn);
                if self.client_manager.active_addr(handle) == Some(addr) {
                    self.client_manager.set_active_addr(handle, None);
                    self.client_manager.set_peer_commit(handle, None);
                    self.client_manager.set_alive(handle, false);
                }
            }
            drop(current);
            // Only transport close is detached; current-session state is already
            // invalidated before the failed send returns to capture.
            tokio::spawn(async move {
                close_connection(&conn).await;
            });
        } else {
            let sender = self.clone();
            spawn_local(async move {
                disconnect(
                    &sender.client_manager,
                    handle,
                    addr,
                    &conn,
                    &sender.conns,
                    &sender.closed,
                )
                .await;
            });
        }
    }

    #[cfg(test)]
    pub(crate) async fn install_test_connection(
        &self,
        handle: ClientHandle,
        addr: SocketAddr,
        conn: Connection,
    ) {
        self.client_manager.set_active_addr(handle, Some(addr));
        self.client_manager.set_alive(handle, true);
        self.peer_identities
            .borrow_mut()
            .insert(handle, (Arc::downgrade(&conn), "fixture".into()));
        self.conns.lock().await.insert(handle, (addr, conn));
    }

    pub(crate) async fn send(
        &self,
        event: ProtoEvent,
        handle: ClientHandle,
    ) -> Result<(), LanMouseConnectionError> {
        let target = self
            .target(handle)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let deadline = tokio::time::Instant::now() + INPUT_SEND_TIMEOUT;
        log::trace!("sending {event} to client {handle}");
        let (buf, len): ([u8; MAX_EVENT_SIZE], usize) = event.into();
        let buf = &buf[..len];
        if let Some(addr) = self.client_manager.active_addr(handle) {
            let conn = {
                let conns = tokio::select! {
                    _ = target.cancellation.cancelled() => return Err(LanMouseConnectionError::NotConnected),
                    result = tokio::time::timeout_at(deadline, self.conns.lock()) => match result {
                        Ok(table) => table,
                        Err(_) => {
                            let conn = self.peer_identities.borrow().get(&handle).and_then(|(conn, _)| conn.upgrade());
                            if let Some(conn) = conn { self.queue_disconnect(handle, addr, conn); }
                            return Err(LanMouseConnectionError::Timeout);
                        }
                    },
                };
                conns
                    .get(&handle)
                    .filter(|(a, _)| *a == addr)
                    .map(|(_, c)| c.clone())
            };
            if let Some(conn) = conn {
                if !self.client_manager.alive(handle) {
                    return Err(LanMouseConnectionError::TargetEmulationDisabled);
                }
                let result = tokio::select! {
                    _ = target.cancellation.cancelled() => Err(LanMouseConnectionError::NotConnected),
                    result = tokio::time::timeout_at(deadline, conn.send(buf)) => match result {
                        Ok(Ok(sent)) if sent == len => Ok(()),
                        Ok(Ok(sent)) => Err(LanMouseConnectionError::Incomplete { sent, expected: len }),
                        Ok(Err(error)) => Err(error.into()),
                        Err(_) => Err(LanMouseConnectionError::Timeout),
                    },
                };
                if let Err(error) = result {
                    log::warn!("client {handle} input send failed: {error}");
                    self.queue_disconnect(handle, addr, conn);
                    return Err(error);
                }
                return Ok(());
            }
        }

        let mut connecting = tokio::select! {
            _ = target.cancellation.cancelled() => return Err(LanMouseConnectionError::NotConnected),
            result = tokio::time::timeout_at(deadline, self.connecting.lock()) => result.map_err(|_| LanMouseConnectionError::Timeout)?,
        };
        if !self
            .client_manager
            .target_is_current(handle, target.revision)
        {
            return Err(LanMouseConnectionError::NotConnected);
        }
        if !connecting
            .get(&handle)
            .is_some_and(|(revision, _)| *revision == target.revision)
        {
            let marker = Rc::new(());
            connecting.insert(handle, (target.revision, marker.clone()));
            let sender = self.clone();
            spawn_local(async move {
                let result = tokio::select! {
                    _ = target.cancellation.cancelled() => Err(LanMouseConnectionError::NotConnected),
                    result = connect_to_handle(&sender, target.clone()) => result,
                };
                let mut attempts = sender.connecting.lock().await;
                finish_attempt(&mut attempts, handle, &marker);
                if let Err(error) = result {
                    log::debug!("client {handle} connection attempt ended: {error}");
                    if sender
                        .client_manager
                        .target_is_current(handle, target.revision)
                    {
                        sender.recv_tx.enqueue(
                            handle,
                            target.revision,
                            None,
                            IncomingEvent::ConnectFailed(error),
                        );
                    }
                }
            });
        }
        Err(LanMouseConnectionError::NotConnected)
    }

    /// Capture the exact target without waiting in the service input loop.
    pub(crate) fn prepare_clipboard(
        &self,
        event: input_event::ClipboardEvent,
        handle: ClientHandle,
        generation: u64,
        cancellation: CancellationToken,
    ) -> Result<crate::clipboard_network::ClipboardRequest, LanMouseConnectionError> {
        let target = self
            .target(handle)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let addr = self
            .client_manager
            .active_addr(handle)
            .ok_or(LanMouseConnectionError::NotConnected)?;
        let table = self
            .conns
            .try_lock()
            .map_err(|_| LanMouseConnectionError::ClipboardBusy)?;
        let conn = table
            .get(&handle)
            .filter(|(a, _)| *a == addr)
            .map(|(_, conn)| conn.clone())
            .ok_or(LanMouseConnectionError::NotConnected)?;
        Ok(crate::clipboard_network::ClipboardRequest {
            addr,
            conn: Some(conn),
            event,
            generation,
            cancellation,
            session_cancellation: Some(target.cancellation),
            outgoing: Some((handle, target.revision)),
        })
    }

    pub(crate) fn clipboard_send_failed(
        &self,
        handle: ClientHandle,
        revision: u64,
        addr: SocketAddr,
        conn: Connection,
    ) {
        if !self.client_manager.target_is_current(handle, revision) {
            return;
        }
        let sender = self.clone();
        spawn_local(async move {
            disconnect(
                &sender.client_manager,
                handle,
                addr,
                &conn,
                &sender.conns,
                &sender.closed,
            )
            .await;
        });
    }
}

fn finish_attempt(
    attempts: &mut HashMap<ClientHandle, (u64, Rc<()>)>,
    handle: ClientHandle,
    marker: &Rc<()>,
) {
    if attempts
        .get(&handle)
        .is_some_and(|(_, current)| Rc::ptr_eq(current, marker))
    {
        attempts.remove(&handle);
    }
}

async fn connect_to_handle(
    sender: &LanMouseConnectionSender,
    target: Target,
) -> Result<(), LanMouseConnectionError> {
    let Target {
        handle, revision, ..
    } = target.clone();
    let client_manager = &sender.client_manager;
    let addrs = client_manager
        .get_ips(handle)
        .ok_or(LanMouseConnectionError::NotConnected)?;
    let port = client_manager.get_port(handle).unwrap_or(DEFAULT_PORT);
    let addrs: Vec<_> = addrs
        .into_iter()
        .map(|ip| SocketAddr::new(ip, port))
        .collect();
    let (conn, addr) = connect_any(&addrs, sender.cert.clone()).await?;
    let peer = conn
        .as_any()
        .downcast_ref::<DTLSConn>()
        .expect("DTLS connection")
        .connection_state()
        .await
        .peer_certificates;
    let Some(peer) = peer.first() else {
        log::warn!("client {handle} presented no certificate at {addr}");
        close_connection(&conn).await;
        return Err(LanMouseConnectionError::NotConnected);
    };
    let fingerprint = crate::crypto::generate_fingerprint(peer);
    let mut current = sender.conns.lock().await;
    if !client_manager.target_is_current(handle, revision) {
        drop(current);
        close_connection(&conn).await;
        return Err(LanMouseConnectionError::NotConnected);
    }
    client_manager.set_active_addr(handle, Some(addr));
    let previous = current.insert(handle, (addr, conn.clone()));
    sender
        .peer_identities
        .borrow_mut()
        .retain(|_, (conn, _)| conn.strong_count() != 0);
    sender
        .peer_identities
        .borrow_mut()
        .insert(handle, (Arc::downgrade(&conn), fingerprint));
    drop(current);

    // Install cancellation-aware consumers before any post-publication await.
    // A cancellation during old-session cleanup must not orphan this conn.
    let ping_response = Rc::new(Cell::new(false));
    spawn_local(receive_loop(
        client_manager.clone(),
        target.clone(),
        addr,
        conn.clone(),
        sender.conns.clone(),
        sender.recv_tx.clone(),
        ping_response.clone(),
    ));
    let ping_conn = conn.clone();
    let heartbeat_sender = sender.clone();
    let cancellation = target.cancellation.clone();
    spawn_local(async move {
        tokio::select! {
            _ = cancellation.cancelled() => {},
            _ = ping_pong(addr, ping_conn.clone(), ping_response) => {},
        }
        disconnect(
            &heartbeat_sender.client_manager,
            handle,
            addr,
            &ping_conn,
            &heartbeat_sender.conns,
            &heartbeat_sender.closed,
        )
        .await;
    });
    // Coalesced wake; Service rechecks the current Arc and target revision.
    sender.clipboard_ready.notify_one();
    log::info!("client {handle} connected @ {addr}");
    sender.recv_tx.enqueue(
        handle,
        revision,
        Some((addr, conn)),
        IncomingEvent::Connected,
    );
    if let Some((_, old)) = previous {
        close_connection(&old).await;
    }
    Ok(())
}

async fn ping_pong(
    addr: SocketAddr,
    conn: Arc<dyn Conn + Send + Sync>,
    ping_response: Rc<Cell<bool>>,
) {
    loop {
        let (buf, len) = ProtoEvent::Ping.into();

        // send 4 pings, at least one must be answered
        for _ in 0..4 {
            match tokio::time::timeout(Duration::from_secs(1), conn.send(&buf[..len])).await {
                Ok(Ok(n)) if n == len => {}
                result => {
                    log::warn!("{addr}: heartbeat send failed or timed out: {result:?}");
                    return;
                }
            }
            log::trace!("PING >->->->->- {addr}");

            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        if !ping_response.replace(false) {
            log::warn!("{addr} did not respond, closing connection");
            return;
        }
    }
}

async fn receive_loop(
    client_manager: ClientManager,
    target: Target,
    addr: SocketAddr,
    conn: Arc<dyn Conn + Send + Sync>,
    conns: Rc<Connections>,
    tx: ReceiveChannels,
    ping_response: Rc<Cell<bool>>,
) {
    let Target {
        handle,
        revision,
        cancellation,
    } = target;
    use lan_mouse_proto::MAX_CLIPBOARD_SIZE;

    // v0.11.0 listeners close on unknown frames. Only reply to a modern
    // listener's Hello, once, without suspending the input/heartbeat reader.
    let mut received_hello = false;
    let mut replied = false;
    let hello = async {
        let (buf, len): ([u8; MAX_EVENT_SIZE], usize) = ProtoEvent::Hello {
            commit: local_commit(),
        }
        .into();
        match tokio::time::timeout(Duration::from_secs(1), conn.send(&buf[..len])).await {
            Ok(Ok(n)) if n == len => {}
            result => log::debug!("hello reply to {addr} failed: {result:?}"),
        }
    };
    tokio::pin!(hello);
    let mut clipboard = ClipboardReader::new();
    let notify = |event| tx.enqueue(handle, revision, Some((addr, conn.clone())), event);
    let progress = |received, total| notify(IncomingEvent::ClipboardProgress { received, total });

    // Buffer needs to be large enough for clipboard data.
    // Use Vec instead of array for large buffers to avoid stack overflow.
    let mut buf = vec![0u8; MAX_CLIPBOARD_SIZE + 5];
    loop {
        let received = tokio::select! {
            _ = cancellation.cancelled() => break,
            _ = &mut hello, if received_hello && !replied => {
                replied = true;
                continue;
            }
            _ = clipboard.maintenance.tick() => {
                if clipboard.maintain(&conn, addr) {
                    progress(0, 0);
                }
                continue;
            }
            result = conn.recv(&mut buf) => result,
        };
        let n = match received {
            Ok(n) => n,
            Err(error) => {
                log::warn!("client {handle} recv error from {addr}: {error}");
                break;
            }
        };
        if n == 0 {
            break;
        }
        let current = conns.lock().await;
        let ours = current
            .get(&handle)
            .is_some_and(|(_, c)| Arc::ptr_eq(c, &conn));
        drop(current);
        if !ours || !client_manager.target_is_current(handle, revision) {
            break;
        }
        if buf[0] == crate::file_transfer::OFFER_TYPE {
            match crate::file_transfer::Offer::decode(&buf[..n]) {
                Ok(offer) => notify(IncomingEvent::FileOffer(offer, addr)),
                Err(error) => log::warn!("invalid file offer from {addr}: {error}"),
            }
            continue;
        }
        let Some(event) = clipboard.decode(&conn, addr, &buf[..n], progress) else {
            continue;
        };

        log::trace!("{addr} <==<==<== {event}");
        match event {
            ProtoEvent::Pong(b) => {
                client_manager.set_active_addr(handle, Some(addr));
                client_manager.set_alive(handle, b);
                ping_response.set(true);
            }
            ProtoEvent::Hello { commit } => {
                client_manager.set_peer_commit(handle, Some(commit));
                received_hello = true;
            }
            event => {
                let received = ReceivedEvent {
                    handle,
                    revision,
                    addr,
                    conn: conn.clone(),
                    event,
                };
                tx.publish(received);
            }
        }
    }

    log::debug!("client {handle} receive task ended @ {addr}");
    disconnect(&client_manager, handle, addr, &conn, &conns, &tx.closed).await;
}

async fn disconnect(
    client_manager: &ClientManager,
    handle: ClientHandle,
    addr: SocketAddr,
    conn: &Connection,
    conns: &Connections,
    closed: &ClosedConnections,
) {
    let mut current = conns.lock().await;
    if current
        .get(&handle)
        .is_some_and(|(_, c)| Arc::ptr_eq(c, conn))
    {
        current.remove(&handle);
        // Publish before awaiting transport close; capture must not wait for I/O.
        closed.publish(client_manager, handle, conn);
        if client_manager.active_addr(handle) == Some(addr) {
            client_manager.set_active_addr(handle, None);
            client_manager.set_peer_commit(handle, None);
            client_manager.set_alive(handle, false);
        }
    }
    drop(current);
    close_connection(conn).await;
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[derive(Default)]
    pub(crate) struct RefusedConnection {
        pub(crate) closed: std::sync::atomic::AtomicBool,
        pub(crate) short_send: bool,
        pub(crate) stall_send: bool,
        pub(crate) stall_close: bool,
        pub(crate) succeed_send: bool,
        pub(crate) sent: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    #[async_trait::async_trait]
    impl Conn for RefusedConnection {
        async fn connect(&self, _: SocketAddr) -> webrtc_util::Result<()> {
            Ok(())
        }
        async fn recv(&self, _: &mut [u8]) -> webrtc_util::Result<usize> {
            std::future::pending().await
        }
        async fn recv_from(&self, _: &mut [u8]) -> webrtc_util::Result<(usize, SocketAddr)> {
            unreachable!()
        }
        async fn send(&self, bytes: &[u8]) -> webrtc_util::Result<usize> {
            self.sent.lock().unwrap().push(bytes.to_vec());
            if self.stall_send {
                return std::future::pending().await;
            }
            if self.short_send {
                Ok(0)
            } else if self.succeed_send {
                Ok(bytes.len())
            } else {
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "test refusal").into())
            }
        }
        async fn send_to(&self, _: &[u8], _: SocketAddr) -> webrtc_util::Result<usize> {
            unreachable!()
        }
        fn local_addr(&self) -> webrtc_util::Result<SocketAddr> {
            Ok("127.0.0.1:1".parse().unwrap())
        }
        fn remote_addr(&self) -> Option<SocketAddr> {
            Some("127.0.0.1:2".parse().unwrap())
        }
        async fn close(&self) -> webrtc_util::Result<()> {
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            if self.stall_close {
                return std::future::pending().await;
            }
            Ok(())
        }
        fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
            self
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clipboard_receiver_is_latest_only_independent_of_capture_and_disable_discards_it() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let mut connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        let conn: Connection = Arc::new(RefusedConnection::default());
        let replaced: Connection = Arc::new(RefusedConnection::default());
        let addr = "127.0.0.1:2".parse().unwrap();
        let revision = clients.target_revision(handle).unwrap();
        clients.set_active_addr(handle, Some(addr));
        sender
            .conns
            .lock()
            .await
            .insert(handle, (addr, conn.clone()));
        sender
            .peer_identities
            .borrow_mut()
            .insert(handle, (Arc::downgrade(&conn), "peer".into()));
        let event = |conn: &Connection, event| ReceivedEvent {
            handle,
            revision,
            addr,
            conn: conn.clone(),
            event,
        };
        let mut notices = sender.clipboard_events();
        sender.set_clipboard_receiving(true);
        for index in 0..1000 {
            sender.recv_tx.publish(event(
                &conn,
                ProtoEvent::Input(input_event::Event::Clipboard(
                    input_event::ClipboardEvent::Text(format!("latest-{index}")),
                )),
            ));
        }
        notices.changed().await.unwrap();
        assert!(
            matches!(sender.take_received_clipboard().unwrap().event, ProtoEvent::Input(input_event::Event::Clipboard(input_event::ClipboardEvent::Text(value))) if value == "latest-999")
        );
        assert!(sender.take_received_clipboard().is_none());
        assert!(
            tokio::time::timeout(Duration::from_millis(5), connection.recv_rx.recv())
                .await
                .is_err()
        ); // capture never needs to poll these updates.
        sender.recv_tx.publish(event(
            &conn,
            ProtoEvent::Input(input_event::Event::Clipboard(
                input_event::ClipboardEvent::Text("discard on disable".into()),
            )),
        ));
        sender.set_clipboard_receiving(false);
        sender.recv_tx.publish(event(
            &conn,
            ProtoEvent::Input(input_event::Event::Clipboard(
                input_event::ClipboardEvent::Text("disabled receipt".into()),
            )),
        ));
        assert!(sender.take_received_clipboard().is_none());
        sender.set_clipboard_receiving(true);
        assert!(sender.take_received_clipboard().is_none());
        sender
            .recv_tx
            .publish(event(&replaced, ProtoEvent::Leave(0, 0.5)));
        sender.recv_tx.publish(event(&conn, ProtoEvent::Ack(0)));
        assert!(matches!(
            connection.recv_incoming().await.1,
            IncomingEvent::Event(ProtoEvent::Ack(0))
        )); // old queued control cannot affect a replacement.
        clients.set_active_addr(handle, None);
        sender.recv_tx.publish(event(&conn, ProtoEvent::Ack(0)));
        sender
            .recv_tx
            .publish(event(&conn, ProtoEvent::Leave(0, 0.5)));
        assert!(matches!(
            connection.recv_incoming().await.1,
            IncomingEvent::Event(ProtoEvent::Leave(..))
        )); // the final current Leave remains usable after EOF.
        clients.set_active_addr(handle, Some(addr));
        clients.set_alive(handle, false);
        assert!(
            sender
                .prepare_clipboard(
                    input_event::ClipboardEvent::Text("input disabled".into()),
                    handle,
                    1,
                    CancellationToken::new()
                )
                .is_ok()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn prepared_clipboard_failures_cleanup_only_the_captured_target() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let other = clients.add_client();
                let addr = "127.0.0.1:2".parse().unwrap();
                let other_addr = "127.0.0.1:3".parse().unwrap();
                clients.set_active_addr(other, Some(other_addr));
                let connection = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = connection.sender();
                let other_conn = Arc::new(RefusedConnection::default());
                sender
                    .conns
                    .lock()
                    .await
                    .insert(other, (other_addr, other_conn.clone()));
                for short_send in [false, true] {
                    clients.set_active_addr(handle, Some(addr));
                    clients.set_alive(handle, true);
                    let conn = Arc::new(RefusedConnection {
                        short_send,
                        ..Default::default()
                    });
                    sender
                        .conns
                        .lock()
                        .await
                        .insert(handle, (addr, conn.clone()));
                    let request = sender
                        .prepare_clipboard(
                            input_event::ClipboardEvent::Text("test".into()),
                            handle,
                            7,
                            CancellationToken::new(),
                        )
                        .unwrap();
                    let mut jobs = crate::clipboard_network::ClipboardJobs::default();
                    jobs.submit(request)
                        .unwrap_or_else(|_| panic!("queue rejected fixture"));
                    let completed = jobs.completed().await;
                    if short_send {
                        assert!(matches!(
                            completed.result,
                            Err(crate::listen::ClipboardSendError::Incomplete { sent: 0, .. })
                        ));
                    } else {
                        assert!(matches!(
                            completed.result,
                            Err(crate::listen::ClipboardSendError::Transport(_))
                        ));
                    }
                    let (completed_handle, revision) = completed.outgoing.unwrap();
                    assert_eq!(completed_handle, handle);
                    sender.clipboard_send_failed(
                        handle,
                        revision,
                        completed.addr,
                        completed.conn.unwrap(),
                    );
                    tokio::time::timeout(Duration::from_secs(1), async {
                        while !conn.closed.load(std::sync::atomic::Ordering::SeqCst) {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                    assert!(clients.active_addr(handle).is_none());
                    assert_eq!(clients.active_addr(other), Some(other_addr));
                    assert!(!other_conn.closed.load(std::sync::atomic::Ordering::SeqCst));
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clipboard_preparation_never_waits_for_table_and_target_changes_cancel_job() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let addr = "127.0.0.1:2".parse().unwrap();
        clients.set_active_addr(handle, Some(addr));
        clients.set_alive(handle, true);
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        let conn: Connection = Arc::new(RefusedConnection::default());
        let mut table = sender.conns.lock().await;
        table.insert(handle, (addr, conn.clone()));
        assert!(matches!(
            sender.prepare_clipboard(
                input_event::ClipboardEvent::Text("test".into()),
                handle,
                1,
                CancellationToken::new()
            ),
            Err(LanMouseConnectionError::ClipboardBusy)
        ));
        drop(table);
        let request = sender
            .prepare_clipboard(
                input_event::ClipboardEvent::Text("test".into()),
                handle,
                1,
                CancellationToken::new(),
            )
            .unwrap();
        assert!(Arc::ptr_eq(request.conn.as_ref().unwrap(), &conn));
        let (_, revision) = request.outgoing.unwrap();
        clients.set_port(handle, 4444);
        assert!(!clients.target_is_current(handle, revision));
        assert!(
            request
                .session_cancellation
                .as_ref()
                .unwrap()
                .is_cancelled()
        );
        let mut jobs = crate::clipboard_network::ClipboardJobs::default();
        jobs.submit(request)
            .unwrap_or_else(|_| panic!("queue rejected fixture"));
        assert!(matches!(
            jobs.completed().await.result,
            Err(crate::listen::ClipboardSendError::Canceled)
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_input_sends_return_errors_and_offline_clipboard_preparation_fails() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let addr = "127.0.0.1:2".parse().unwrap();
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        clients.set_active_addr(handle, Some(addr));
        clients.set_alive(handle, true);
        sender
            .conns
            .lock()
            .await
            .insert(handle, (addr, Arc::new(RefusedConnection::default())));
        assert!(sender.send(ProtoEvent::Ping, handle).await.is_err());
        assert!(clients.active_addr(handle).is_none());
        assert!(
            sender
                .prepare_clipboard(
                    input_event::ClipboardEvent::Text("offline".into()),
                    handle,
                    0,
                    CancellationToken::new()
                )
                .is_err()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_capture_cancels_session_without_affecting_other_target() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        let other = clients.add_client();
        clients.activate_client(handle);
        clients.activate_client(other);
        let old_token = clients.target_token(handle).unwrap();
        let other_token = clients.target_token(other).unwrap();
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let own = Arc::new(RefusedConnection::default());
        let peer = Arc::new(RefusedConnection::default());
        let addr = "127.0.0.1:2".parse().unwrap();
        clients.set_active_addr(handle, Some(addr));
        clients.set_alive(handle, true);
        connection.sender.conns.lock().await.extend([
            (handle, (addr, own.clone() as Connection)),
            (other, (addr, peer.clone() as Connection)),
        ]);
        connection.abort_capture(
            handle,
            connection.capture_revision(handle).unwrap(),
            connection.prepare_cleanup(handle).as_ref(),
        );
        assert!(old_token.is_cancelled());
        assert!(!clients.target_token(handle).unwrap().is_cancelled());
        assert!(!other_token.is_cancelled());
        assert!(clients.active_addr(handle).is_none());
        tokio::time::timeout(Duration::from_millis(100), async {
            while !own.closed.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!peer.closed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!connection.sender.conns.lock().await.contains_key(&handle));
        assert!(connection.sender.conns.lock().await.contains_key(&other));
        connection.abort_capture(
            handle,
            connection.capture_revision(handle).unwrap(),
            connection.prepare_cleanup(handle).as_ref(),
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_release_abort_preserves_replacement_even_with_contended_table() {
        tokio::task::LocalSet::new()
            .run_until(async {
                for change_revision in [false, true] {
                    for contended in [false, true] {
                        let clients = ClientManager::default();
                        let handle = clients.add_client();
                        clients.activate_client(handle);
                        let other = clients.add_client();
                        clients.activate_client(other);
                        let connection = LanMouseConnection::new(
                            Certificate::generate_self_signed(vec![]).unwrap(),
                            clients.clone(),
                        );
                        let sender = connection.sender();
                        let old = Arc::new(RefusedConnection::default());
                        let replacement = Arc::new(RefusedConnection::default());
                        let healthy = Arc::new(RefusedConnection::default());
                        let addr = "127.0.0.1:2".parse().unwrap();
                        sender
                            .install_test_connection(handle, addr, old.clone())
                            .await;
                        sender
                            .install_test_connection(
                                other,
                                "127.0.0.1:3".parse().unwrap(),
                                healthy.clone(),
                            )
                            .await;
                        let cleanup = connection.prepare_cleanup(handle).unwrap();
                        if change_revision {
                            clients.invalidate_target(handle);
                        }
                        sender
                            .install_test_connection(handle, addr, replacement.clone())
                            .await;
                        let fresh_token = clients.target_token(handle).unwrap();
                        let other_token = clients.target_token(other).unwrap();
                        let held = if contended {
                            Some(sender.conns.lock().await)
                        } else {
                            None
                        };
                        connection.abort_cleanup(&cleanup);
                        assert!(!fresh_token.is_cancelled());
                        drop(held);
                        tokio::time::timeout(Duration::from_secs(1), async {
                            while !old.closed.load(std::sync::atomic::Ordering::SeqCst) {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .unwrap();
                        assert!(!replacement.closed.load(std::sync::atomic::Ordering::SeqCst));
                        assert!(!healthy.closed.load(std::sync::atomic::Ordering::SeqCst));
                        assert!(!fresh_token.is_cancelled());
                        assert!(!other_token.is_cancelled());
                        assert_eq!(clients.active_addr(handle), Some(addr));
                        assert!(clients.alive(handle));
                        let current = sender.conns.lock().await;
                        let replacement_conn: Connection = replacement.clone();
                        assert!(Arc::ptr_eq(&current[&handle].1, &replacement_conn));
                        drop(current);
                        sender.terminate().await;
                    }
                }
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn native_release_without_transport_snapshot_checks_original_revision() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let connection = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = connection.sender();
                let original = connection.capture_revision(handle).unwrap();
                clients.invalidate_target(handle);
                let current = Arc::new(RefusedConnection {
                    stall_close: true,
                    ..Default::default()
                });
                sender
                    .install_test_connection(
                        handle,
                        "127.0.0.1:2".parse().unwrap(),
                        current.clone(),
                    )
                    .await;
                let fresh_token = clients.target_token(handle).unwrap();
                let held = sender.conns.lock().await;
                connection.abort_capture_at_revision(handle, original);
                drop(held);
                tokio::task::yield_now().await;
                assert!(!fresh_token.is_cancelled());
                assert!(!current.closed.load(std::sync::atomic::Ordering::SeqCst));
                assert!(clients.active_addr(handle).is_some());
                connection.abort_capture_at_revision(
                    handle,
                    connection.capture_revision(handle).unwrap(),
                );
                assert!(fresh_token.is_cancelled());
                assert!(clients.active_addr(handle).is_none());
                assert!(sender.conns.lock().await.get(&handle).is_none());
                sender.terminate().await;
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn input_connection_table_wait_is_bounded_and_cleans_after_contention() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let connection = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = connection.sender();
                let addr = "127.0.0.1:2".parse().unwrap();
                let transport = Arc::new(RefusedConnection {
                    succeed_send: true,
                    ..Default::default()
                });
                sender
                    .install_test_connection(handle, addr, transport.clone())
                    .await;
                let guard = sender.conns.lock().await;
                assert!(matches!(
                    tokio::time::timeout(
                        Duration::from_millis(400),
                        sender.send(ProtoEvent::Ping, handle)
                    )
                    .await
                    .unwrap(),
                    Err(LanMouseConnectionError::Timeout)
                ));
                assert!(transport.sent.lock().unwrap().is_empty());
                drop(guard);
                tokio::time::timeout(Duration::from_millis(100), async {
                    while clients.active_addr(handle).is_some() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(connection.take_disconnected(), vec![handle]);
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn input_deadline_short_send_cleanup_budget_and_replacement_are_safe() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        let addr = "127.0.0.1:2".parse().unwrap();
        for (stall, short) in [(true, false), (false, true)] {
            let conn = Arc::new(RefusedConnection {
                stall_send: stall,
                stall_close: true,
                short_send: short,
                ..Default::default()
            });
            sender
                .install_test_connection(handle, addr, conn.clone())
                .await;
            let result = tokio::time::timeout(
                Duration::from_millis(400),
                sender.send(ProtoEvent::Ack(0), handle),
            )
            .await
            .unwrap();
            if stall {
                assert!(matches!(result, Err(LanMouseConnectionError::Timeout)));
            } else {
                assert!(matches!(
                    result,
                    Err(LanMouseConnectionError::Incomplete { .. })
                ));
            }
            assert!(clients.active_addr(handle).is_none());
            assert_eq!(connection.take_disconnected(), vec![handle]);
        }
        let stalled = Arc::new(RefusedConnection {
            stall_send: true,
            ..Default::default()
        });
        sender
            .install_test_connection(handle, addr, stalled.clone())
            .await;
        let cleanup = connection.prepare_cleanup(handle).unwrap();
        let events = vec![ProtoEvent::Ack(0); 100];
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_millis(400),
                connection.send_cleanup(cleanup, events)
            )
            .await
            .unwrap(),
            Err(LanMouseConnectionError::Timeout)
        ));
        assert_eq!(stalled.sent.lock().unwrap().len(), 1);
        let old = Arc::new(RefusedConnection {
            succeed_send: true,
            ..Default::default()
        });
        sender
            .install_test_connection(handle, addr, old.clone())
            .await;
        let cleanup = connection.prepare_cleanup(handle).unwrap();
        let replacement = Arc::new(RefusedConnection {
            succeed_send: true,
            ..Default::default()
        });
        sender
            .install_test_connection(handle, addr, replacement.clone())
            .await;
        assert!(
            connection
                .send_cleanup(cleanup, vec![ProtoEvent::Leave(0, 0.5)])
                .await
                .is_err()
        );
        assert!(old.sent.lock().unwrap().is_empty());
        assert!(replacement.sent.lock().unwrap().is_empty());
        assert_eq!(clients.active_addr(handle), Some(addr));
        let cleanup = connection.prepare_cleanup(handle).unwrap();
        let events = vec![
            ProtoEvent::Ack(0),
            ProtoEvent::Pong(true),
            ProtoEvent::Leave(0, 0.5),
        ];
        connection
            .send_cleanup(cleanup, events.clone())
            .await
            .unwrap();
        let received: Vec<_> = replacement
            .sent
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| lan_mouse_proto::decode_event_frame(bytes).unwrap())
            .collect();
        assert_eq!(received.len(), events.len());
        for (actual, expected) in received.iter().zip(events) {
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn close_notice_precedes_stalled_transport_cleanup_and_heartbeat_send_is_bounded() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        let addr = "127.0.0.1:2".parse().unwrap();
        let conn: Connection = Arc::new(RefusedConnection {
            stall_close: true,
            ..Default::default()
        });
        sender
            .peer_identities
            .borrow_mut()
            .insert(handle, (Arc::downgrade(&conn), "peer".into()));
        clients.set_active_addr(handle, Some(addr));
        sender
            .conns
            .lock()
            .await
            .insert(handle, (addr, conn.clone()));
        let close = disconnect(&clients, handle, addr, &conn, &sender.conns, &sender.closed);
        tokio::pin!(close);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut close)
                .await
                .is_err()
        );
        assert_eq!(connection.take_disconnected(), vec![handle]);
        assert!(clients.active_addr(handle).is_none());
        assert!(sender.conns.try_lock().is_ok());
        close.await; // transport cleanup itself has the existing one-second bound.
        let stalled: Connection = Arc::new(RefusedConnection {
            stall_send: true,
            ..Default::default()
        });
        tokio::time::timeout(
            Duration::from_millis(1500),
            ping_pong(addr, stalled, Rc::new(Cell::new(false))),
        )
        .await
        .unwrap();
        let short: Connection = Arc::new(RefusedConnection {
            short_send: true,
            ..Default::default()
        });
        tokio::time::timeout(
            Duration::from_millis(100),
            ping_pong(addr, short, Rc::new(Cell::new(false))),
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn close_notices_coalesce_filter_replacement_revision_and_do_not_keep_sessions_alive() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        clients.activate_client(handle);
        let connection = LanMouseConnection::new(
            Certificate::generate_self_signed(vec![]).unwrap(),
            clients.clone(),
        );
        let sender = connection.sender();
        let addr = "127.0.0.1:2".parse().unwrap();
        let old: Connection = Arc::new(RefusedConnection::default());
        let new: Connection = Arc::new(RefusedConnection::default());
        sender
            .peer_identities
            .borrow_mut()
            .insert(handle, (Arc::downgrade(&old), "peer".into()));
        for _ in 0..1000 {
            sender.closed.publish(&clients, handle, &old);
        }
        assert_eq!(sender.closed.pending.borrow().len(), 1);
        assert_eq!(connection.take_disconnected(), vec![handle]);
        assert!(connection.take_disconnected().is_empty());
        sender.closed.publish(&clients, handle, &old);
        sender
            .peer_identities
            .borrow_mut()
            .insert(handle, (Arc::downgrade(&new), "peer".into()));
        assert!(connection.take_disconnected().is_empty());
        sender.closed.publish(&clients, handle, &new);
        clients.invalidate_target(handle);
        assert!(connection.take_disconnected().is_empty());
        clients.set_active_addr(handle, Some(addr));
        sender
            .conns
            .lock()
            .await
            .insert(handle, (addr, new.clone()));
        // A stale close cannot publish a notice for the new current transport.
        disconnect(&clients, handle, addr, &old, &sender.conns, &sender.closed).await;
        assert!(connection.take_disconnected().is_empty());
        disconnect(&clients, handle, addr, &new, &sender.conns, &sender.closed).await;
        disconnect(&clients, handle, addr, &new, &sender.conns, &sender.closed).await;
        let weak = Arc::downgrade(&new);
        drop(new);
        assert!(weak.upgrade().is_none());
        // An unrelated handshake may prune this now-dead Weak metadata.
        sender.peer_identities.borrow_mut().remove(&handle);
        assert_eq!(connection.take_disconnected(), vec![handle]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn old_disconnect_preserves_replacement_and_other_device() {
        let clients = ClientManager::default();
        let handle = clients.add_client();
        let other = clients.add_client();
        let addr = "127.0.0.1:2".parse().unwrap();
        let old: Connection = Arc::new(RefusedConnection::default());
        let new: Connection = Arc::new(RefusedConnection::default());
        let conns = Mutex::new(HashMap::from([
            (handle, (addr, new.clone())),
            (other, (addr, old.clone())),
        ]));
        clients.set_active_addr(handle, Some(addr));
        clients.set_alive(handle, true);
        disconnect(
            &clients,
            handle,
            addr,
            &old,
            &conns,
            &ClosedConnections::default(),
        )
        .await;
        assert_eq!(clients.active_addr(handle), Some(addr));
        assert!(clients.alive(handle));
        assert_eq!(conns.lock().await.len(), 2);
        disconnect(
            &clients,
            handle,
            addr,
            &new,
            &conns,
            &ClosedConnections::default(),
        )
        .await;
        assert_eq!(clients.active_addr(handle), None);
        assert!(!clients.alive(handle));
        assert!(conns.lock().await.contains_key(&other));
    }

    #[test]
    fn old_attempt_cleanup_preserves_replacement_even_at_same_revision() {
        let old = Rc::new(());
        let new = Rc::new(());
        let mut attempts = HashMap::from([(1, (7, new.clone()))]);
        finish_attempt(&mut attempts, 1, &old);
        assert!(attempts.contains_key(&1));
        finish_attempt(&mut attempts, 1, &new);
        assert!(attempts.is_empty());
    }

    #[tokio::test]
    async fn changed_target_starts_new_real_handshake_without_waiting_for_old_timeout() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let old_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let new_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.set_fix_ips(handle, vec!["127.0.0.1".parse().unwrap()]);
                clients.set_port(handle, old_peer.local_addr().unwrap().port());
                clients.activate_client(handle);
                let owner = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = owner.sender();
                let old_token = clients.target_token(handle).unwrap();
                assert!(sender.send(ProtoEvent::Ping, handle).await.is_err());
                let mut packet = [0u8; 2048];
                tokio::time::timeout(Duration::from_secs(2), old_peer.recv_from(&mut packet))
                    .await
                    .unwrap()
                    .unwrap();
                clients.set_port(handle, new_peer.local_addr().unwrap().port());
                assert!(old_token.is_cancelled());
                assert!(sender.send(ProtoEvent::Ping, handle).await.is_err());
                tokio::time::timeout(Duration::from_secs(2), new_peer.recv_from(&mut packet))
                    .await
                    .unwrap()
                    .unwrap();
                clients.remove_client(handle);
                tokio::time::timeout(Duration::from_secs(1), async {
                    loop {
                        if sender.connecting.lock().await.is_empty() {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert!(clients.active_addr(handle).is_none());
                while old_peer.try_recv_from(&mut packet).is_ok() {}
                // Neither loopback peer replies: no old DTLS handshake should keep
                // retransmitting after the cancellation has unwound its tasks.
                assert!(
                    tokio::time::timeout(
                        Duration::from_millis(1300),
                        old_peer.recv_from(&mut packet)
                    )
                    .await
                    .is_err()
                );
            })
            .await;
    }

    #[tokio::test]
    async fn cancellation_wakes_idle_receiver_and_closes_its_connection() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let owner = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = owner.sender();
                let target = sender.target(handle).unwrap();
                let mock = Arc::new(RefusedConnection::default());
                let conn: Connection = mock.clone();
                let addr = "127.0.0.1:2".parse().unwrap();
                sender
                    .conns
                    .lock()
                    .await
                    .insert(handle, (addr, conn.clone()));
                clients.set_active_addr(handle, Some(addr));
                clients.set_alive(handle, true);
                let task = spawn_local(receive_loop(
                    clients.clone(),
                    target,
                    addr,
                    conn,
                    sender.conns.clone(),
                    sender.recv_tx.clone(),
                    Rc::new(Cell::new(false)),
                ));
                tokio::task::yield_now().await;
                clients.set_port(handle, 1234);
                tokio::time::timeout(Duration::from_secs(1), task)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(mock.closed.load(std::sync::atomic::Ordering::SeqCst));
                assert!(sender.conns.lock().await.is_empty());
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn failed_connection_reaches_capture_and_does_not_wedge_next_attempt() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let mut owner = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients,
                );
                for _ in 0..2 {
                    assert!(matches!(
                        owner.send(ProtoEvent::Ping, handle).await,
                        Err(LanMouseConnectionError::NotConnected)
                    ));
                    assert!(matches!(
                        tokio::time::timeout(Duration::from_secs(1), owner.recv_incoming()).await,
                        Ok((h, IncomingEvent::ConnectFailed(LanMouseConnectionError::NotConnected)))
                            if h == handle
                    ));
                }
            })
            .await;
    }

    #[test]
    fn retransmit_cache_is_session_scoped_and_expiring() {
        let conn: Connection = Arc::new(RefusedConnection::default());
        let other: Connection = Arc::new(RefusedConnection::default());
        let mut pending = PendingTransfers::default();
        for id in [42, 43] {
            pending.entries.insert(
                transfer_key(&conn, id),
                PendingTransfer {
                    conn: Arc::downgrade(&conn),
                    encoded: vec![7; 4096],
                    touched: tokio::time::Instant::now(),
                },
            );
            pending.bytes += 4096;
        }
        assert!(pending.resends(&other, 42, &[0]).is_empty());
        assert_eq!(pending.resends(&conn, 42, &[0]).len(), 1);
        for entry in pending.entries.values_mut() {
            entry.touched -= PENDING_TTL;
        }
        assert!(pending.resends(&conn, 42, &[0]).is_empty());
        assert_eq!(pending.bytes, 4096);
        assert!(pending.expire().is_none());
        assert_eq!(pending.bytes, 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn outgoing_hello_is_reply_only_and_file_offer_preserves_input_and_retries() {
        use crate::listen::test_support;
        tokio::task::LocalSet::new()
            .run_until(async {
                let (conn, peer) = test_support::datagram_pair().await;
                let addr = peer.local_addr().unwrap();
                let clients = ClientManager::default();
                let handle = clients.add_client();
                clients.activate_client(handle);
                let mut owner = LanMouseConnection::new(
                    Certificate::generate_self_signed(vec![]).unwrap(),
                    clients.clone(),
                );
                let sender = owner.sender();
                sender
                    .install_test_connection(handle, addr, conn.clone())
                    .await;
                let (file_conn, file_addr) = sender.file_connection(handle).await.unwrap();
                assert!(Arc::ptr_eq(&file_conn, &conn));
                assert_eq!(file_addr, addr);
                let task = spawn_local(receive_loop(
                    clients.clone(),
                    sender.target(handle).unwrap(),
                    addr,
                    conn,
                    sender.conns.clone(),
                    sender.recv_tx.clone(),
                    Rc::new(Cell::new(false)),
                ));
                let mut response = [0; MAX_EVENT_SIZE];
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), peer.recv(&mut response))
                        .await
                        .is_err()
                );
                let (hello, len): ([u8; MAX_EVENT_SIZE], usize) = ProtoEvent::Hello {
                    commit: *b"peer1234",
                }
                .into();
                peer.send(&hello[..len]).await.unwrap();
                peer.send(&hello[..len]).await.unwrap();
                let n = tokio::time::timeout(Duration::from_secs(1), peer.recv(&mut response))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(
                    lan_mouse_proto::decode_event_frame(&response[..n]),
                    Ok(ProtoEvent::Hello { commit }) if commit == local_commit()
                ));
                assert_eq!(
                    clients.get_state(handle).unwrap().1.peer_commit,
                    Some(*b"peer1234")
                );
                peer.send(&[crate::file_transfer::OFFER_TYPE])
                    .await
                    .unwrap();
                peer.send(&test_support::file_offer_packet()).await.unwrap();
                let (ack, len): ([u8; MAX_EVENT_SIZE], usize) = ProtoEvent::Ack(7).into();
                peer.send(&ack[..len]).await.unwrap();
                tokio::time::timeout(Duration::from_secs(1), async {
                    assert!(matches!(
                        owner.recv_incoming().await,
                        (h, IncomingEvent::FileOffer(offer, a))
                            if h == handle && a == addr && offer.total == 1024
                    ));
                    assert!(matches!(
                        owner.recv_incoming().await.1,
                        IncomingEvent::Event(ProtoEvent::Ack(7))
                    ));
                })
                .await
                .unwrap();
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), peer.recv(&mut response))
                        .await
                        .is_err(),
                    "a repeated Hello must not elicit another reply"
                );
                assert!(test_support::missing_fragment_during_motion(&peer).await);
                task.abort();
            })
            .await;
    }

    #[test]
    fn bind_addr_matches_target_family() {
        let v4: SocketAddr = "192.168.1.1:4242".parse().unwrap();
        assert!(bind_addr_for(v4).is_ipv4());
        let v6: SocketAddr = "[fe80::1]:4242".parse().unwrap();
        assert!(bind_addr_for(v6).is_ipv6());
    }
}
