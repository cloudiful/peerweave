use crate::cancel::Cancel;
use crate::error::{PeerError, PeerResult};
use crate::identity::{Capability, PeerId, PeerIdentity};
use crate::limits::Limits;
use crate::transport::{PeerFrame, PeerReader, PeerWriter};
use crate::wire::{PROTOCOL_VERSION, WireMessage, decode_message, encode_message};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as SyncMutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout};

mod tasks;
use tasks::TaskRegistry;

pub struct RequestContext {
    pub peer: PeerId,
    pub capability: Capability,
    pub payload: Vec<u8>,
    pub cancel: Cancel,
}

type HandlerFuture = Pin<Box<dyn Future<Output = PeerResult<Vec<u8>>> + Send>>;

pub trait CapabilityHandler: Send + Sync {
    fn call(&self, context: RequestContext) -> HandlerFuture;
}

impl<F, Fut> CapabilityHandler for F
where
    F: Fn(RequestContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = PeerResult<Vec<u8>>> + Send + 'static,
{
    fn call(&self, context: RequestContext) -> HandlerFuture {
        Box::pin(self(context))
    }
}

#[derive(Clone, Debug)]
pub struct RequestOptions {
    pub timeout: Duration,
    pub cancel: Cancel,
}

impl RequestOptions {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            cancel: Cancel::new(),
        }
    }
}

impl Default for RequestOptions {
    fn default() -> Self {
        Self::new(Duration::from_secs(10))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ForwardRule {
    pub caller: PeerId,
    pub target: PeerId,
    pub capability: Capability,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerEvent {
    pub peer: PeerId,
    pub payload: Vec<u8>,
}

pub struct EventReceiver {
    receiver: mpsc::Receiver<PeerEvent>,
}

impl EventReceiver {
    pub async fn recv(&mut self) -> Option<PeerEvent> {
        self.receiver.recv().await
    }

    pub fn try_recv(&mut self) -> Result<PeerEvent, mpsc::error::TryRecvError> {
        self.receiver.try_recv()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeHealth {
    pub live_peers: usize,
    pub pending_requests: usize,
    pub in_flight_requests: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerHealth {
    pub peer: PeerId,
    pub session_id: u64,
    pub live: bool,
    pub pending_requests: usize,
    pub in_flight_requests: usize,
}

struct Outbound {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

struct PeerConnection {
    identity: PeerIdentity,
    session_id: u64,
    cancel: Cancel,
    outbound: mpsc::Sender<Outbound>,
    queue_bytes: Arc<Semaphore>,
    pending: SyncMutex<HashMap<u64, oneshot::Sender<PeerResult<Vec<u8>>>>>,
    in_flight: AtomicUsize,
    alive: AtomicBool,
    done: watch::Receiver<bool>,
}

impl PeerConnection {
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    async fn wait_done(&self) {
        let mut receiver = self.done.clone();
        if *receiver.borrow() {
            return;
        }
        let _ = receiver.wait_for(|done| *done).await;
    }
}

struct NodeInner {
    limits: Limits,
    cancel: Cancel,
    attach_lock: AsyncMutex<()>,
    peers: SyncMutex<HashMap<PeerId, Arc<PeerConnection>>>,
    handlers: SyncMutex<HashMap<Capability, Arc<dyn CapabilityHandler>>>,
    forward_rules: SyncMutex<HashSet<ForwardRule>>,
    events_tx: SyncMutex<Option<mpsc::Sender<PeerEvent>>>,
    next_session_id: AtomicU64,
    next_request_id: AtomicU64,
    tasks: AsyncMutex<JoinSet<()>>,
    shutdown: AtomicBool,
}

pub struct Node {
    inner: Arc<NodeInner>,
    events: SyncMutex<Option<mpsc::Receiver<PeerEvent>>>,
}

#[derive(Clone)]
pub struct PeerHandle {
    inner: Arc<NodeInner>,
    connection: Arc<PeerConnection>,
}

impl Node {
    pub fn new(limits: Limits) -> PeerResult<Self> {
        limits.validate()?;
        let (events_tx, events_rx) = mpsc::channel(limits.max_events);
        let inner = Arc::new(NodeInner {
            limits,
            cancel: Cancel::new(),
            attach_lock: AsyncMutex::new(()),
            peers: SyncMutex::new(HashMap::new()),
            handlers: SyncMutex::new(HashMap::new()),
            forward_rules: SyncMutex::new(HashSet::new()),
            events_tx: SyncMutex::new(Some(events_tx)),
            next_session_id: AtomicU64::new(1),
            next_request_id: AtomicU64::new(1),
            tasks: AsyncMutex::new(JoinSet::new()),
            shutdown: AtomicBool::new(false),
        });
        Ok(Self {
            inner,
            events: SyncMutex::new(Some(events_rx)),
        })
    }

    pub fn take_events(&self) -> Option<EventReceiver> {
        self.events
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .map(|receiver| EventReceiver { receiver })
    }

    pub fn publish_capability<F, Fut>(&self, capability: Capability, handler: F) -> PeerResult<()>
    where
        F: Fn(RequestContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = PeerResult<Vec<u8>>> + Send + 'static,
    {
        validate_capability_name(capability.as_str(), &self.inner.limits)?;
        let handler: Arc<dyn CapabilityHandler> = Arc::new(handler);
        self.inner
            .handlers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(capability, handler);
        Ok(())
    }

    pub fn local_capabilities(&self) -> Vec<Capability> {
        let mut capabilities: Vec<_> = self
            .inner
            .handlers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .keys()
            .cloned()
            .collect();
        capabilities.sort();
        capabilities
    }

    pub fn authorize_forward(&self, rule: ForwardRule) -> PeerResult<()> {
        validate_peer_id(&rule.caller, &self.inner.limits)?;
        validate_peer_id(&rule.target, &self.inner.limits)?;
        validate_capability_name(rule.capability.as_str(), &self.inner.limits)?;
        if rule.caller == rule.target {
            return Err(PeerError::ForwardDenied {
                target: rule.target.to_string(),
                capability: rule.capability.to_string(),
            });
        }
        self.inner
            .forward_rules
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(rule);
        Ok(())
    }

    pub async fn attach_peer<R, W>(
        &self,
        reader: R,
        writer: W,
        identity: PeerIdentity,
    ) -> PeerResult<PeerHandle>
    where
        R: PeerReader + Send + 'static,
        W: PeerWriter + Send + 'static,
    {
        validate_identity(&identity, &self.inner.limits)?;
        if self.inner.shutdown.load(Ordering::Acquire) {
            return Err(PeerError::Closed);
        }
        let _attach = self.inner.attach_lock.lock().await;
        if self.inner.shutdown.load(Ordering::Acquire) {
            return Err(PeerError::Closed);
        }
        {
            let mut tasks = self.inner.tasks.lock().await;
            while tasks.try_join_next().is_some() {}
        }
        let old = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&identity.id);
        if let Some(old) = old {
            old.cancel.cancel();
            old.wait_done().await;
        }
        if self.inner.shutdown.load(Ordering::Acquire) {
            return Err(PeerError::Closed);
        }
        let session_id = self.inner.next_session_id.fetch_add(1, Ordering::Relaxed);
        let cancel = Cancel::new();
        let (done_tx, done_rx) = watch::channel(false);
        let (outbound, outbound_rx) = mpsc::channel::<Outbound>(self.inner.limits.max_queue_frames);
        let queue_bytes = Arc::new(Semaphore::new(self.inner.limits.max_queue_bytes));
        let connection = Arc::new(PeerConnection {
            identity,
            session_id,
            cancel,
            outbound,
            queue_bytes,
            pending: SyncMutex::new(HashMap::new()),
            in_flight: AtomicUsize::new(0),
            alive: AtomicBool::new(true),
            done: done_rx,
        });
        self.inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(connection.identity.id.clone(), connection.clone());
        let node = self.inner.clone();
        let session_connection = connection.clone();
        {
            let mut tasks = self.inner.tasks.lock().await;
            tasks.spawn(async move {
                run_session(
                    node,
                    session_connection,
                    reader,
                    writer,
                    outbound_rx,
                    done_tx,
                )
                .await;
            });
        }
        Ok(PeerHandle {
            inner: self.inner.clone(),
            connection,
        })
    }

    pub fn handle(&self, peer: &PeerId) -> Option<PeerHandle> {
        let connection = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(peer)
            .filter(|connection| connection.is_alive())
            .cloned()?;
        Some(PeerHandle {
            inner: self.inner.clone(),
            connection,
        })
    }

    pub fn peers(&self) -> Vec<PeerIdentity> {
        let mut peers: Vec<_> = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .filter(|connection| connection.is_alive())
            .map(|connection| connection.identity.clone())
            .collect();
        peers.sort_by(|left, right| left.id.cmp(&right.id));
        peers
    }

    pub fn peers_with_capability(&self, capability: &Capability) -> Vec<PeerId> {
        let mut peers: Vec<_> = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .filter(|connection| {
                connection.is_alive() && connection.identity.has_capability(capability)
            })
            .map(|connection| connection.identity.id.clone())
            .collect();
        peers.sort();
        peers
    }

    pub fn is_live(&self, peer: &PeerId) -> bool {
        self.inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(peer)
            .is_some_and(|connection| connection.is_alive())
    }

    pub async fn send_event(&self, peer: &PeerId, payload: Vec<u8>) -> PeerResult<()> {
        self.send_event_with(
            peer,
            payload,
            Cancel::new(),
            self.inner.limits.queue_timeout,
        )
        .await
    }

    pub async fn send_event_with(
        &self,
        peer: &PeerId,
        payload: Vec<u8>,
        cancel: Cancel,
        wait: Duration,
    ) -> PeerResult<()> {
        let connection = self.current_connection(peer)?;
        send_event_connection(&self.inner, &connection, payload, cancel, wait).await
    }

    pub async fn request(
        &self,
        peer: &PeerId,
        capability: &Capability,
        payload: Vec<u8>,
        wait: Duration,
    ) -> PeerResult<Vec<u8>> {
        self.request_with(peer, capability, payload, RequestOptions::new(wait))
            .await
    }

    pub async fn request_with(
        &self,
        peer: &PeerId,
        capability: &Capability,
        payload: Vec<u8>,
        options: RequestOptions,
    ) -> PeerResult<Vec<u8>> {
        let connection = self.current_connection(peer)?;
        request_connection(&self.inner, connection, capability, payload, options).await
    }

    pub async fn forward(
        &self,
        via: &PeerId,
        target: &PeerId,
        capability: &Capability,
        payload: Vec<u8>,
        wait: Duration,
    ) -> PeerResult<Vec<u8>> {
        self.forward_with(via, target, capability, payload, RequestOptions::new(wait))
            .await
    }

    pub async fn forward_with(
        &self,
        via: &PeerId,
        target: &PeerId,
        capability: &Capability,
        payload: Vec<u8>,
        options: RequestOptions,
    ) -> PeerResult<Vec<u8>> {
        if via == target {
            return Err(PeerError::ForwardDenied {
                target: target.to_string(),
                capability: capability.to_string(),
            });
        }
        validate_peer_id(target, &self.inner.limits)?;
        validate_capability_name(capability.as_str(), &self.inner.limits)?;
        check_payload(&payload, &self.inner.limits)?;
        let connection = self.current_connection(via)?;
        issue_request(
            &self.inner,
            connection,
            options,
            |request_id, session_id| WireMessage::Forward {
                session_id,
                request_id,
                target: target.to_string(),
                capability: capability.to_string(),
                payload,
            },
        )
        .await
    }

    pub async fn detach_peer(&self, peer: &PeerId) -> bool {
        let _attach = self.inner.attach_lock.lock().await;
        let connection = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(peer);
        if let Some(connection) = connection {
            connection.cancel.cancel();
            connection.wait_done().await;
            true
        } else {
            false
        }
    }

    pub fn health(&self) -> NodeHealth {
        let peers = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut live_peers = 0;
        let mut pending_requests = 0;
        let mut in_flight_requests = 0;
        for connection in peers.values().filter(|connection| connection.is_alive()) {
            live_peers += 1;
            pending_requests += connection
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .len();
            in_flight_requests += connection.in_flight.load(Ordering::Acquire);
        }
        NodeHealth {
            live_peers,
            pending_requests,
            in_flight_requests,
        }
    }

    pub fn peer_health(&self, peer: &PeerId) -> Option<PeerHealth> {
        let connection = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(peer)
            .cloned()?;
        Some(peer_health(&connection))
    }

    pub async fn shutdown(&self) {
        let _attach = self.inner.attach_lock.lock().await;
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.cancel.cancel();
        let connections: Vec<_> = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
            .cloned()
            .collect();
        for connection in &connections {
            connection.cancel.cancel();
        }
        let mut tasks = self.inner.tasks.lock().await;
        while tasks.join_next().await.is_some() {}
        self.inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }

    fn current_connection(&self, peer: &PeerId) -> PeerResult<Arc<PeerConnection>> {
        let connection = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(peer)
            .cloned()
            .ok_or_else(|| PeerError::UnknownPeer(peer.to_string()))?;
        if !connection.is_alive() {
            return Err(PeerError::UnknownPeer(peer.to_string()));
        }
        Ok(connection)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.cancel.cancel();
        let peers = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for connection in peers.values() {
            connection.cancel.cancel();
        }
    }
}

impl PeerHandle {
    pub fn peer_id(&self) -> &PeerId {
        &self.connection.identity.id
    }

    pub fn session_id(&self) -> u64 {
        self.connection.session_id
    }

    pub fn is_current(&self) -> bool {
        if !self.connection.is_alive() {
            return false;
        }
        self.inner
            .peers
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&self.connection.identity.id)
            .is_some_and(|current| current.session_id == self.connection.session_id)
    }

    pub fn health(&self) -> PeerHealth {
        peer_health(&self.connection)
    }

    pub async fn send_event(&self, payload: Vec<u8>) -> PeerResult<()> {
        self.send_event_with(payload, Cancel::new(), self.inner.limits.queue_timeout)
            .await
    }

    pub async fn send_event_with(
        &self,
        payload: Vec<u8>,
        cancel: Cancel,
        wait: Duration,
    ) -> PeerResult<()> {
        self.ensure_current()?;
        send_event_connection(&self.inner, &self.connection, payload, cancel, wait).await
    }

    pub async fn request(
        &self,
        capability: &Capability,
        payload: Vec<u8>,
        wait: Duration,
    ) -> PeerResult<Vec<u8>> {
        self.request_with(capability, payload, RequestOptions::new(wait))
            .await
    }

    pub async fn request_with(
        &self,
        capability: &Capability,
        payload: Vec<u8>,
        options: RequestOptions,
    ) -> PeerResult<Vec<u8>> {
        self.ensure_current()?;
        request_connection(
            &self.inner,
            self.connection.clone(),
            capability,
            payload,
            options,
        )
        .await
    }

    pub async fn close(&self) {
        if self.is_current() {
            self.connection.cancel.cancel();
            self.connection.wait_done().await;
        }
    }

    fn ensure_current(&self) -> PeerResult<()> {
        if self.is_current() {
            Ok(())
        } else {
            Err(PeerError::StaleSession)
        }
    }
}

impl std::fmt::Debug for PeerHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerHandle")
            .field("peer", &self.connection.identity.id)
            .field("session_id", &self.connection.session_id)
            .field("alive", &self.connection.is_alive())
            .finish()
    }
}

fn validate_identity(identity: &PeerIdentity, limits: &Limits) -> PeerResult<()> {
    validate_peer_id(&identity.id, limits)?;
    for capability in &identity.capabilities {
        validate_capability_name(capability.as_str(), limits)?;
    }
    Ok(())
}

fn validate_peer_id(peer: &PeerId, limits: &Limits) -> PeerResult<()> {
    let value = peer.as_str();
    if value.is_empty() || value.len() > limits.max_peer_id_bytes {
        return Err(PeerError::InvalidIdentity(
            "peer id length is out of range".to_string(),
        ));
    }
    Ok(())
}

fn validate_capability_name(capability: &str, limits: &Limits) -> PeerResult<()> {
    if capability.is_empty() || capability.len() > limits.max_capability_bytes {
        return Err(PeerError::InvalidIdentity(
            "capability length is out of range".to_string(),
        ));
    }
    Ok(())
}

fn check_payload(payload: &[u8], limits: &Limits) -> PeerResult<()> {
    if payload.len() > limits.max_payload_bytes {
        return Err(PeerError::FrameTooLarge {
            size: payload.len(),
            limit: limits.max_payload_bytes,
        });
    }
    Ok(())
}

fn peer_health(connection: &PeerConnection) -> PeerHealth {
    PeerHealth {
        peer: connection.identity.id.clone(),
        session_id: connection.session_id,
        live: connection.is_alive(),
        pending_requests: connection
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len(),
        in_flight_requests: connection.in_flight.load(Ordering::Acquire),
    }
}

fn transport_error(operation: &'static str, error: anyhow::Error) -> PeerError {
    PeerError::from_anyhow(operation, error)
}

fn error_code(error: &PeerError) -> u16 {
    match error {
        PeerError::CapabilityDenied { .. } | PeerError::ForwardDenied { .. } => 403,
        PeerError::UnknownPeer(_) => 404,
        PeerError::Timeout(_) | PeerError::IdleTimeout(_) | PeerError::WriteTimeout(_) => 408,
        PeerError::QueueFull | PeerError::RequestLimit => 429,
        PeerError::Cancelled => 499,
        PeerError::InvalidFrame(_)
        | PeerError::Protocol(_)
        | PeerError::InvalidLimit(_)
        | PeerError::InvalidIdentity(_)
        | PeerError::FrameTooLarge { .. } => 400,
        PeerError::HandlerFailed => 500,
        PeerError::Remote { code, .. } => *code,
        _ => 500,
    }
}

fn bounded_error_message(limits: &Limits, error: &PeerError) -> String {
    let mut message = error.to_string();
    if message.is_empty() {
        message.push_str("error");
    }
    if message.len() > limits.max_error_bytes {
        let mut end = limits.max_error_bytes;
        while end > 0 && !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    if message.is_empty() {
        message.push_str("error");
    }
    message
}

fn error_frame(
    limits: &Limits,
    session_id: u64,
    request_id: u64,
    error: &PeerError,
) -> WireMessage {
    WireMessage::Error {
        session_id,
        request_id,
        code: error_code(error),
        message: bounded_error_message(limits, error),
    }
}

async fn send_error_response(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    request_id: u64,
    error: &PeerError,
) {
    let response = error_frame(&node.limits, connection.session_id, request_id, error);
    let _ = send_wire_with_timeout(
        node,
        connection,
        &response,
        node.limits.queue_timeout,
        &connection.cancel,
    )
    .await;
}

async fn send_encoded(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    bytes: Vec<u8>,
    wait: Duration,
    cancel: &Cancel,
) -> PeerResult<()> {
    if !connection.is_alive() {
        return Err(PeerError::StaleSession);
    }
    cancel.check()?;
    let size = bytes.len();
    if size > node.limits.max_frame_bytes {
        return Err(PeerError::FrameTooLarge {
            size,
            limit: node.limits.max_frame_bytes,
        });
    }
    if size > node.limits.max_queue_bytes {
        return Err(PeerError::FrameTooLarge {
            size,
            limit: node.limits.max_queue_bytes,
        });
    }
    let permits = u32::try_from(size.max(1)).map_err(|_| PeerError::FrameTooLarge {
        size,
        limit: node.limits.max_queue_bytes,
    })?;
    let acquire = connection.queue_bytes.clone().acquire_many_owned(permits);
    let permit = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(PeerError::Cancelled),
        result = timeout(wait, acquire) => match result {
            Err(_) => return Err(PeerError::Timeout(wait)),
            Ok(Err(_)) => return Err(PeerError::Closed),
            Ok(Ok(permit)) => permit,
        },
    };
    let outbound = Outbound {
        bytes,
        _permit: permit,
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(PeerError::Cancelled),
        result = timeout(wait, connection.outbound.send(outbound)) => match result {
            Err(_) => Err(PeerError::Timeout(wait)),
            Ok(Err(_)) => Err(PeerError::Closed),
            Ok(Ok(())) => Ok(()),
        },
    }
}

async fn send_wire_with_timeout(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    message: &WireMessage,
    wait: Duration,
    cancel: &Cancel,
) -> PeerResult<()> {
    let bytes = encode_message(message, &node.limits)?;
    send_encoded(node, connection, bytes, wait, cancel).await
}

fn try_send_cancel(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    session_id: u64,
    request_id: u64,
) {
    if !connection.is_alive() {
        return;
    }
    let message = WireMessage::Cancel {
        session_id,
        request_id,
    };
    let Ok(bytes) = encode_message(&message, &node.limits) else {
        return;
    };
    let Ok(permits) = u32::try_from(bytes.len().max(1)) else {
        return;
    };
    if bytes.len() > node.limits.max_queue_bytes {
        return;
    }
    let Ok(permit) = connection
        .queue_bytes
        .clone()
        .try_acquire_many_owned(permits)
    else {
        return;
    };
    let _ = connection.outbound.try_send(Outbound {
        bytes,
        _permit: permit,
    });
}

struct PendingGuard {
    node: Arc<NodeInner>,
    connection: Arc<PeerConnection>,
    request_id: u64,
    armed: bool,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let removed = self
            .connection
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.request_id);
        if removed.is_some() {
            try_send_cancel(
                &self.node,
                &self.connection,
                self.connection.session_id,
                self.request_id,
            );
        }
    }
}

async fn send_event_connection(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    payload: Vec<u8>,
    cancel: Cancel,
    wait: Duration,
) -> PeerResult<()> {
    check_payload(&payload, &node.limits)?;
    let message = WireMessage::Event {
        session_id: connection.session_id,
        payload,
    };
    send_wire_with_timeout(node, connection, &message, wait, &cancel).await
}

async fn issue_request<F>(
    node: &Arc<NodeInner>,
    connection: Arc<PeerConnection>,
    options: RequestOptions,
    build: F,
) -> PeerResult<Vec<u8>>
where
    F: FnOnce(u64, u64) -> WireMessage,
{
    options.cancel.check()?;
    if !connection.is_alive() {
        return Err(PeerError::StaleSession);
    }
    let request_id = node.next_request_id.fetch_add(1, Ordering::Relaxed);
    let (sender, receiver) = oneshot::channel();
    {
        let mut pending = connection
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if pending.len() >= node.limits.max_in_flight {
            return Err(PeerError::RequestLimit);
        }
        pending.insert(request_id, sender);
    }
    let guard = PendingGuard {
        node: node.clone(),
        connection: connection.clone(),
        request_id,
        armed: true,
    };
    let deadline = Instant::now() + options.timeout;
    let message = build(request_id, connection.session_id);
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        drop(guard);
        return Err(PeerError::Timeout(options.timeout));
    }
    if let Err(error) =
        send_wire_with_timeout(node, &connection, &message, remaining, &options.cancel).await
    {
        drop(guard);
        return Err(error);
    }
    let result = tokio::select! {
        biased;
        _ = options.cancel.cancelled() => Err(PeerError::Cancelled),
        _ = sleep_until(deadline) => Err(PeerError::Timeout(options.timeout)),
        result = receiver => match result {
            Ok(value) => value,
            Err(_) => Err(PeerError::Disconnected),
        },
    };
    drop(guard);
    result
}

async fn request_connection(
    node: &Arc<NodeInner>,
    connection: Arc<PeerConnection>,
    capability: &Capability,
    payload: Vec<u8>,
    options: RequestOptions,
) -> PeerResult<Vec<u8>> {
    validate_capability_name(capability.as_str(), &node.limits)?;
    check_payload(&payload, &node.limits)?;
    if !connection.identity.has_capability(capability) {
        return Err(PeerError::CapabilityDenied {
            capability: capability.to_string(),
        });
    }
    let capability_value = capability.to_string();
    issue_request(node, connection, options, |request_id, session_id| {
        WireMessage::Request {
            session_id,
            request_id,
            capability: capability_value.clone(),
            payload,
        }
    })
    .await
}

fn resolve_forward_target(
    node: &NodeInner,
    caller: &PeerId,
    target: &str,
    capability: &str,
) -> PeerResult<Arc<PeerConnection>> {
    let target_id = PeerId::new(target);
    let cap = Capability::new(capability);
    let denied = || PeerError::ForwardDenied {
        target: target.to_string(),
        capability: capability.to_string(),
    };
    if target_id == *caller {
        return Err(denied());
    }
    let authorized = node
        .forward_rules
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .contains(&ForwardRule {
            caller: caller.clone(),
            target: target_id.clone(),
            capability: cap.clone(),
        });
    if !authorized {
        return Err(denied());
    }
    let connection = node
        .peers
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&target_id)
        .cloned()
        .ok_or_else(denied)?;
    if !connection.is_alive() || !connection.identity.has_capability(&cap) {
        return Err(denied());
    }
    Ok(connection)
}

async fn handle_incoming(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    message: WireMessage,
    handlers: &mut TaskRegistry,
) -> PeerResult<()> {
    let session_id = connection.session_id;
    match message {
        WireMessage::Event { payload, .. } => {
            let sender = node
                .events_tx
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            if let Some(sender) = sender {
                let event = PeerEvent {
                    peer: connection.identity.id.clone(),
                    payload,
                };
                let _ = sender.send(event).await;
            }
        }
        WireMessage::Request {
            request_id,
            capability,
            payload,
            ..
        } => {
            if handlers.contains(request_id) {
                send_error_response(
                    node,
                    connection,
                    request_id,
                    &PeerError::Protocol("duplicate active request id".to_string()),
                )
                .await;
                return Ok(());
            }
            let capability = Capability::new(capability);
            let handler = node
                .handlers
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .get(&capability)
                .cloned();
            let Some(handler) = handler else {
                let error = PeerError::CapabilityDenied {
                    capability: capability.to_string(),
                };
                send_error_response(node, connection, request_id, &error).await;
                return Ok(());
            };
            if handlers.len() >= node.limits.max_in_flight {
                send_error_response(node, connection, request_id, &PeerError::RequestLimit).await;
                return Ok(());
            }
            let request_cancel = Cancel::new();
            let context = RequestContext {
                peer: connection.identity.id.clone(),
                capability: capability.clone(),
                payload,
                cancel: request_cancel.clone(),
            };
            let task_node = node.clone();
            let task_connection = connection.clone();
            handlers.spawn(
                request_id,
                request_cancel,
                async move {
                    let task_node_inner = task_node.clone();
                    let result = match timeout(
                        task_node.limits.handler_timeout,
                        handler.call(context),
                    )
                    .await
                    {
                        Err(_) => Err(PeerError::Timeout(task_node.limits.handler_timeout)),
                        Ok(result) => result,
                    };
                    let response = match result {
                        Ok(payload) => WireMessage::Response {
                            session_id,
                            request_id,
                            payload,
                        },
                        Err(error) => {
                            error_frame(&task_node_inner.limits, session_id, request_id, &error)
                        }
                    };
                    let is_response = matches!(response, WireMessage::Response { .. });
                    let send_result = send_wire_with_timeout(
                        &task_node_inner,
                        &task_connection,
                        &response,
                        task_node_inner.limits.queue_timeout,
                        &task_connection.cancel,
                    )
                    .await;
                    if is_response && let Err(error) = send_result {
                        let fallback =
                            error_frame(&task_node_inner.limits, session_id, request_id, &error);
                        let _ = send_wire_with_timeout(
                            &task_node_inner,
                            &task_connection,
                            &fallback,
                            task_node_inner.limits.queue_timeout,
                            &task_connection.cancel,
                        )
                        .await;
                    }
                },
                &connection.in_flight,
            );
        }
        WireMessage::Forward {
            request_id,
            target,
            capability,
            payload,
            ..
        } => {
            if handlers.contains(request_id) {
                send_error_response(
                    node,
                    connection,
                    request_id,
                    &PeerError::Protocol("duplicate active request id".to_string()),
                )
                .await;
                return Ok(());
            }
            let resolved =
                resolve_forward_target(node, &connection.identity.id, &target, &capability);
            let target_connection = match resolved {
                Ok(target_connection) => target_connection,
                Err(error) => {
                    send_error_response(node, connection, request_id, &error).await;
                    return Ok(());
                }
            };
            if handlers.len() >= node.limits.max_in_flight {
                send_error_response(node, connection, request_id, &PeerError::RequestLimit).await;
                return Ok(());
            }
            let request_cancel = Cancel::new();
            let target_capability = Capability::new(capability);
            let task_node = node.clone();
            let task_connection = connection.clone();
            handlers.spawn(
                request_id,
                request_cancel.clone(),
                async move {
                    let options = RequestOptions {
                        timeout: task_node.limits.forward_timeout,
                        cancel: request_cancel,
                    };
                    let result = request_connection(
                        &task_node,
                        target_connection,
                        &target_capability,
                        payload,
                        options,
                    )
                    .await;
                    let response = match result {
                        Ok(payload) => WireMessage::Response {
                            session_id,
                            request_id,
                            payload,
                        },
                        Err(error) => {
                            error_frame(&task_node.limits, session_id, request_id, &error)
                        }
                    };
                    let _ = send_wire_with_timeout(
                        &task_node,
                        &task_connection,
                        &response,
                        task_node.limits.queue_timeout,
                        &task_connection.cancel,
                    )
                    .await;
                },
                &connection.in_flight,
            );
        }
        WireMessage::Response {
            request_id,
            payload,
            ..
        } => {
            let sender = connection
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&request_id);
            if let Some(sender) = sender {
                let _ = sender.send(Ok(payload));
            }
        }
        WireMessage::Error {
            request_id,
            code,
            message,
            ..
        } => {
            let sender = connection
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&request_id);
            if let Some(sender) = sender {
                let _ = sender.send(Err(PeerError::Remote { code, message }));
            }
        }
        WireMessage::Cancel { request_id, .. } => {
            handlers.cancel(request_id);
        }
        WireMessage::Hello { .. } => {
            return Err(PeerError::Protocol("duplicate hello".to_string()));
        }
    }
    Ok(())
}

async fn read_loop<R: PeerReader>(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    reader: &mut R,
    handlers: &mut TaskRegistry,
    cancel: &Cancel,
) -> PeerResult<()> {
    let mut remote_session_id = None;
    loop {
        let frame = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PeerError::Cancelled),
            joined = handlers.next(&connection.in_flight), if handlers.len() > 0 => {
                if let Some(end) = joined
                    && end.failed
                    && let Some(request_id) = end.request_id
                {
                    send_error_response(node, connection, request_id, &PeerError::HandlerFailed)
                        .await;
                }
                continue;
            }
            result = timeout(node.limits.session_idle_timeout, reader.recv()) => match result {
                Err(_) => return Err(PeerError::IdleTimeout(node.limits.session_idle_timeout)),
                Ok(Err(error)) => return Err(transport_error("node read", error)),
                Ok(Ok(None)) => return Err(PeerError::Disconnected),
                Ok(Ok(Some(frame))) => frame,
            },
        };
        let PeerFrame::Binary(bytes) = frame else {
            return Err(PeerError::Protocol("expected binary frame".to_string()));
        };
        let message = decode_message(&bytes, &node.limits)?;
        match &message {
            WireMessage::Hello {
                version,
                session_id,
            } => {
                if remote_session_id.is_some() {
                    return Err(PeerError::Protocol("duplicate hello".to_string()));
                }
                if *version != PROTOCOL_VERSION {
                    return Err(PeerError::Protocol(
                        "unsupported protocol version".to_string(),
                    ));
                }
                if *session_id == 0 {
                    return Err(PeerError::Protocol("remote session id is zero".to_string()));
                }
                remote_session_id = Some(*session_id);
            }
            _ => {
                let Some(remote) = remote_session_id else {
                    return Err(PeerError::Protocol("missing hello".to_string()));
                };
                if message.session_id() != remote {
                    return Err(PeerError::Protocol("session id mismatch".to_string()));
                }
                handle_incoming(node, connection, message, handlers).await?;
            }
        }
    }
}

async fn write_binary<W: PeerWriter>(
    writer: &mut W,
    bytes: Vec<u8>,
    wait: Duration,
    cancel: &Cancel,
) -> PeerResult<()> {
    let write = async {
        writer
            .send_binary(bytes)
            .await
            .map_err(|error| transport_error("node write", error))?;
        writer
            .flush()
            .await
            .map_err(|error| transport_error("node flush", error))
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(PeerError::Cancelled),
        result = timeout(wait, write) => match result {
            Err(_) => Err(PeerError::WriteTimeout(wait)),
            Ok(result) => result,
        },
    }
}

async fn write_loop<W: PeerWriter>(
    node: &Arc<NodeInner>,
    connection: &Arc<PeerConnection>,
    writer: &mut W,
    outbound_rx: &mut mpsc::Receiver<Outbound>,
    cancel: &Cancel,
) -> PeerResult<()> {
    let hello = encode_message(
        &WireMessage::Hello {
            version: PROTOCOL_VERSION,
            session_id: connection.session_id,
        },
        &node.limits,
    )?;
    write_binary(writer, hello, node.limits.write_timeout, cancel).await?;
    loop {
        let outbound = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(PeerError::Cancelled),
            item = outbound_rx.recv() => match item {
                Some(outbound) => outbound,
                None => return Err(PeerError::Closed),
            },
        };
        let Outbound { bytes, _permit } = outbound;
        write_binary(writer, bytes, node.limits.write_timeout, cancel).await?;
        drop(_permit);
    }
}

async fn run_session<R, W>(
    node: Arc<NodeInner>,
    connection: Arc<PeerConnection>,
    mut reader: R,
    mut writer: W,
    mut outbound_rx: mpsc::Receiver<Outbound>,
    done_tx: watch::Sender<bool>,
) where
    R: PeerReader + Send,
    W: PeerWriter + Send,
{
    let mut handlers = TaskRegistry::new();
    let cancel = connection.cancel.clone();
    let outcome = {
        let read = read_loop(&node, &connection, &mut reader, &mut handlers, &cancel);
        let write = write_loop(&node, &connection, &mut writer, &mut outbound_rx, &cancel);
        tokio::pin!(read);
        tokio::pin!(write);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Ok(()),
            result = &mut read => result,
            result = &mut write => result,
        }
    };
    connection.alive.store(false, Ordering::Release);
    connection.cancel.cancel();
    let pending = {
        let mut pending = connection
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        std::mem::take(&mut *pending)
    };
    let failure_is_disconnect = !matches!(&outcome, Ok(()) | Err(PeerError::Cancelled));
    for (_, sender) in pending {
        let error = if failure_is_disconnect {
            PeerError::Disconnected
        } else {
            PeerError::Closed
        };
        let _ = sender.send(Err(error));
    }
    handlers.abort_all_and_drain(&connection.in_flight).await;
    let peers = node.peers.lock().unwrap_or_else(|error| error.into_inner());
    let current = peers
        .get(&connection.identity.id)
        .is_some_and(|current| current.session_id == connection.session_id);
    drop(peers);
    if current {
        let mut peers = node.peers.lock().unwrap_or_else(|error| error.into_inner());
        if peers
            .get(&connection.identity.id)
            .is_some_and(|current| current.session_id == connection.session_id)
        {
            peers.remove(&connection.identity.id);
        }
    }
    let _ = done_tx.send_replace(true);
}
