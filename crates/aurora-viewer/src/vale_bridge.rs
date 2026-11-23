//! Linux-only, loopback JSON/WebSocket bridge for the Vale app.
//!
//! The async socket tasks authenticate and marshal requests only. The App
//! drains `BridgeRequest`s on its UI thread before touching viewer state.

use anyhow::{Context, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::{Ipv4Addr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{WebSocketStream, accept_async_with_config};

const PORTS: std::ops::RangeInclusive<u16> = 17_944..=17_951;
const REQUEST_QUEUE: usize = 32;
const EVENT_QUEUE: usize = 128;
const MAX_CLIENTS: usize = 8;
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_SUBSCRIPTION_EVENTS: usize = 16;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct Server {
    port: u16,
    events_path: PathBuf,
    events_file: Mutex<File>,
    requests: mpsc::Receiver<BridgeRequest>,
    events: broadcast::Sender<Value>,
    stop: watch::Sender<bool>,
    _task: JoinHandle<()>,
}

pub(crate) struct BridgeRequest {
    pub(crate) body: Value,
    reply: Option<oneshot::Sender<Value>>,
}

impl BridgeRequest {
    pub(crate) fn respond(mut self, response: Value) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(response);
        }
    }
}

impl Server {
    pub(crate) fn start(runtime: &tokio::runtime::Handle) -> anyhow::Result<Self> {
        let token = read_token_hash()?;
        let (listener, port) = bind_loopback()?;
        let events_path = event_log_path()?;
        let events_file = open_event_log(&events_path)?;
        let (request_tx, requests) = mpsc::channel(REQUEST_QUEUE);
        let (events, _) = broadcast::channel(EVENT_QUEUE);
        let (stop, stop_rx) = watch::channel(false);
        let task_events = events.clone();
        let task = runtime.spawn(async move {
            let listener = match TcpListener::from_std(listener) {
                Ok(listener) => listener,
                Err(error) => {
                    log::warn!("Vale bridge listener failed: {error}");
                    return;
                }
            };
            let permits = Arc::new(Semaphore::new(MAX_CLIENTS));
            let mut stop_rx = stop_rx;
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, peer)) = accepted else {
                            continue;
                        };
                        if !peer.ip().is_loopback() {
                            continue;
                        }
                        let Ok(permit) = permits.clone().try_acquire_owned() else {
                            continue;
                        };
                        let requests = request_tx.clone();
                        let events = task_events.clone();
                        let token = token;
                        let stop_rx = stop_rx.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(error) = serve_client(stream, token, requests, events, stop_rx).await {
                                log::debug!("Vale bridge client disconnected: {error}");
                            }
                        });
                    }
                }
            }
        });
        log::info!("Vale bridge listening on 127.0.0.1:{port}");
        Ok(Self {
            port,
            events_path,
            events_file: Mutex::new(events_file),
            requests,
            events,
            stop,
            _task: task,
        })
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn events_path(&self) -> &Path {
        &self.events_path
    }

    pub(crate) fn try_request(&mut self) -> Option<BridgeRequest> {
        self.requests.try_recv().ok()
    }

    pub(crate) fn publish(&self, event: Value) {
        if let Ok(mut file) = self.events_file.lock()
            && let Err(error) = writeln!(file, "{event}")
        {
            log::warn!("Vale bridge event log write failed: {error}");
        }
        let _ = self.events.send(event);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

fn bind_loopback() -> anyhow::Result<(StdTcpListener, u16)> {
    let mut last_error = None;
    for port in PORTS {
        match StdTcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
            Ok(listener) => {
                listener.set_nonblocking(true).context("set Vale bridge listener nonblocking")?;
                return Ok((listener, port));
            }
            Err(error) => last_error = Some(error),
        }
    }
    bail!(
        "no Vale bridge port available in 17944-17951: {}",
        last_error.map_or_else(|| "bind failed".to_owned(), |e| e.to_string())
    )
}

fn event_log_path() -> anyhow::Result<PathBuf> {
    let data = directories::BaseDirs::new()
        .context("home directory unavailable")?
        .data_local_dir()
        .to_path_buf();
    Ok(data.join("auroraviewer").join("vale-bridge").join("sl_events.ndjson"))
}

fn open_event_log(path: &Path) -> anyhow::Result<File> {
    let parent = path.parent().context("Vale bridge event log path has no parent")?;
    std::fs::create_dir_all(parent).context("create Vale bridge event log directory")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).context("protect Vale bridge event log directory")?;
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path).context("open Vale bridge event log")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .context("protect Vale bridge event log")?;
    }
    Ok(file)
}

fn read_token_hash() -> anyhow::Result<[u8; 32]> {
    let home = directories::BaseDirs::new()
        .context("home directory unavailable")?
        .home_dir()
        .to_path_buf();
    let path: PathBuf = home.join(".hermes").join("sl_bridge.token");
    let metadata = std::fs::symlink_metadata(&path).context("Vale bridge token file unavailable")?;
    if !metadata.file_type().is_file() {
        bail!("Vale bridge token must be a regular file");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            bail!("Vale bridge token file must be owner-only (0600)");
        }
    }
    use std::io::Read;
    let mut file = std::fs::File::open(&path).context("Vale bridge token file unreadable")?;
    let mut contents = String::new();
    std::io::Read::by_ref(&mut file)
        .take(4097)
        .read_to_string(&mut contents)
        .context("Vale bridge token file unreadable")?;
    if contents.len() > 4096 {
        bail!("Vale bridge token is too large");
    }
    let token = contents.lines().next().unwrap_or_default().trim();
    if token.is_empty() {
        bail!("Vale bridge token is empty or invalid");
    }
    Ok(token_digest(token))
}

fn token_digest(token: &str) -> [u8; 32] {
    let digest = Sha256::digest(token.as_bytes());
    let mut out = [0; 32];
    out.copy_from_slice(&digest);
    out
}

fn token_matches(expected: &[u8; 32], provided: &str) -> bool {
    let actual = token_digest(provided);
    expected.iter().zip(actual.iter()).fold(0u8, |diff, (a, b)| diff | (a ^ b)) == 0
}

pub(crate) fn draft_requested(request: &Value) -> bool {
    request.get("draft").and_then(Value::as_bool).unwrap_or(true)
}

async fn serve_client(
    stream: TcpStream,
    token: [u8; 32],
    requests: mpsc::Sender<BridgeRequest>,
    events: broadcast::Sender<Value>,
    mut stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut config = WebSocketConfig::default();
    config.max_message_size = Some(MAX_MESSAGE_BYTES);
    config.max_frame_size = Some(MAX_MESSAGE_BYTES);
    let mut socket = tokio::time::timeout(HANDSHAKE_TIMEOUT, accept_async_with_config(stream, Some(config)))
        .await
        .context("Vale bridge WebSocket handshake timed out")??;
    let mut authenticated = false;
    let auth_deadline = tokio::time::Instant::now() + AUTH_TIMEOUT;
    let mut subscribed_events = Vec::new();
    let mut event_rx = events.subscribe();

    loop {
        enum Next {
            AuthTimeout,
            Frame(Option<Result<Message, tokio_tungstenite::tungstenite::Error>>),
            Event(Result<Value, broadcast::error::RecvError>),
            Stop,
        }
        let next = tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() { Next::Stop } else { continue }
            }
            _ = tokio::time::sleep_until(auth_deadline), if !authenticated => Next::AuthTimeout,
            frame = socket.next() => Next::Frame(frame),
            event = event_rx.recv(), if !subscribed_events.is_empty() => Next::Event(event),
        };
        match next {
            Next::AuthTimeout | Next::Stop | Next::Frame(None) => break,
            Next::Frame(Some(Err(error))) => return Err(error.into()),
            Next::Frame(Some(Ok(Message::Text(text)))) => {
                if !handle_request(
                    &mut socket,
                    text.as_ref(),
                    &token,
                    &requests,
                    &events,
                    &mut event_rx,
                    &mut authenticated,
                    &mut subscribed_events,
                )
                .await?
                {
                    break;
                }
            }
            Next::Frame(Some(Ok(Message::Ping(payload)))) => socket.send(Message::Pong(payload)).await?,
            Next::Frame(Some(Ok(Message::Close(_)))) => break,
            Next::Frame(Some(Ok(Message::Binary(_)))) => {
                send_reply(
                    &mut socket,
                    serde_json::json!({"op":"error","ok":false,"error":"text frames required"}),
                )
                .await?;
                break;
            }
            Next::Frame(Some(Ok(Message::Pong(_)))) => {}
            Next::Frame(Some(Ok(_))) => {}
            Next::Event(Ok(event)) => {
                let op = event.get("op").and_then(Value::as_str).unwrap_or_default();
                if subscribed_events.iter().any(|name| name == op) {
                    send_event(&mut socket, event).await?;
                }
            }
            Next::Event(Err(broadcast::error::RecvError::Lagged(_))) => continue,
            Next::Event(Err(broadcast::error::RecvError::Closed)) => break,
        }
    }
    Ok(())
}

async fn handle_request(
    socket: &mut WebSocketStream<TcpStream>,
    raw: &str,
    token: &[u8; 32],
    requests: &mpsc::Sender<BridgeRequest>,
    events: &broadcast::Sender<Value>,
    event_rx: &mut broadcast::Receiver<Value>,
    authenticated: &mut bool,
    subscribed_events: &mut Vec<String>,
) -> Result<bool, tokio_tungstenite::tungstenite::Error> {
    let request: Value = match serde_json::from_str(raw) {
        Ok(request) => request,
        Err(_) => {
            send_reply(socket, serde_json::json!({"op":"error","ok":false,"error":"invalid_json"})).await?;
            return Ok(true);
        }
    };
    let op = request.get("op").and_then(Value::as_str).unwrap_or("unknown").to_owned();
    if op == "auth" {
        let supplied = request.get("token").and_then(Value::as_str).unwrap_or_default();
        *authenticated = token_matches(token, supplied);
        send_reply(socket, serde_json::json!({"op":"auth","ok":*authenticated})).await?;
        return Ok(*authenticated);
    }
    if !*authenticated {
        send_reply(socket, serde_json::json!({"op":op,"ok":false,"error":"auth_required"})).await?;
        return Ok(false);
    }
    if op == "subscribe" {
        let requested: Vec<String> = request
            .get("events")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .take(MAX_SUBSCRIPTION_EVENTS)
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        *subscribed_events = requested
            .iter()
            .filter(|name| matches!(name.as_str(), "im" | "chat"))
            .cloned()
            .collect();
        subscribed_events.dedup();
        if !subscribed_events.is_empty() {
            *event_rx = events.subscribe();
        }
        let unsupported: Vec<&str> = requested
            .iter()
            .filter(|name| !matches!(name.as_str(), "im" | "chat"))
            .map(String::as_str)
            .collect();
        send_reply(
            socket,
            serde_json::json!({"op":"subscribe","ok":true,"subscribed":subscribed_events,"unsupported":unsupported}),
        )
        .await?;
        return Ok(true);
    }
    if op == "ping" {
        send_reply(socket, serde_json::json!({"op":"ping","ok":true})).await?;
        return Ok(true);
    }
    let (reply, response) = oneshot::channel();
    let operation = op.clone();
    match requests.try_send(BridgeRequest {
        body: request,
        reply: Some(reply),
    }) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            send_reply(socket, serde_json::json!({"op":operation,"ok":false,"error":"busy"})).await?;
            return Ok(true);
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            send_reply(socket, serde_json::json!({"op":operation,"ok":false,"error":"viewer_unavailable"})).await?;
            return Ok(false);
        }
    }
    match tokio::time::timeout(REQUEST_TIMEOUT, response).await {
        Ok(Ok(response)) => send_reply(socket, response).await?,
        Ok(Err(_)) => send_reply(socket, serde_json::json!({"op":operation,"ok":false,"error":"viewer_unavailable"})).await?,
        Err(_) => send_reply(socket, serde_json::json!({"op":operation,"ok":false,"error":"ui_thread_timeout"})).await?,
    }
    Ok(true)
}

async fn send_reply(socket: &mut WebSocketStream<TcpStream>, response: Value) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let mut text = response.to_string();
    if text.len() > MAX_MESSAGE_BYTES {
        let op = response.get("op").and_then(Value::as_str).unwrap_or("error");
        text = serde_json::json!({"op":op,"ok":false,"error":"response_too_large"}).to_string();
    }
    socket.send(Message::Text(text.into())).await
}

async fn send_event(socket: &mut WebSocketStream<TcpStream>, event: Value) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let text = event.to_string();
    if text.len() <= MAX_MESSAGE_BYTES {
        socket.send(Message::Text(text.into())).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listener_ports_match_vale_discovery_range() {
        assert_eq!(*PORTS.start(), 17_944);
        assert_eq!(*PORTS.end(), 17_951);
    }

    #[test]
    fn authentication_matches_only_the_exact_token() {
        let expected = token_digest("synthetic-bridge-token");
        assert!(token_matches(&expected, "synthetic-bridge-token"));
        assert!(!token_matches(&expected, "synthetic-bridge-t0ken"));
        assert!(!token_matches(&expected, ""));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn websocket_auth_subscribe_request_and_push_follow_client_contract() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = mpsc::channel(4);
        let (events, _) = broadcast::channel(4);
        let server_events = events.clone();
        let token = token_digest("protocol-test-token");
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_stop_tx, stop_rx) = watch::channel(false);
            serve_client(stream, token, request_tx, server_events, stop_rx).await.unwrap();
        });

        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{address}/")).await.unwrap();
        client
            .send(Message::Text(
                serde_json::json!({"op":"auth","token":"protocol-test-token"}).to_string().into(),
            ))
            .await
            .unwrap();
        let auth: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(auth, serde_json::json!({"op":"auth","ok":true}));

        client
            .send(Message::Text(
                serde_json::json!({"op":"subscribe","events":["im","chat","future"]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let subscription: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(subscription["ok"], true);
        assert_eq!(subscription["subscribed"], serde_json::json!(["im", "chat"]));
        assert_eq!(subscription["unsupported"], serde_json::json!(["future"]));

        client
            .send(Message::Text(serde_json::json!({"op":"ping"}).to_string().into()))
            .await
            .unwrap();
        let ping: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(ping, serde_json::json!({"op":"ping","ok":true}));

        client
            .send(Message::Text(serde_json::json!({"op":"get_status"}).to_string().into()))
            .await
            .unwrap();
        let request = request_rx.recv().await.unwrap();
        assert_eq!(request.body["op"], "get_status");
        request.respond(serde_json::json!({"op":"get_status","ok":true,"agent":"test-agent"}));
        let status: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(status["agent"], "test-agent");

        events
            .send(serde_json::json!({"op":"im","session":"session","message":"synthetic"}))
            .unwrap();
        let event: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(event["op"], "im");
        assert_eq!(event["message"], "synthetic");

        events
            .send(serde_json::json!({"op":"chat","session":"nearby","message":"synthetic local chat"}))
            .unwrap();
        let event: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(event["op"], "chat");
        assert_eq!(event["message"], "synthetic local chat");

        client.close(None).await.unwrap();
        server_task.await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unauthenticated_requests_do_not_reach_the_viewer_queue() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, mut request_rx) = mpsc::channel(4);
        let (events, _) = broadcast::channel(4);
        let server_events = events.clone();
        let token = token_digest("protocol-test-token");
        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (_stop_tx, stop_rx) = watch::channel(false);
            serve_client(stream, token, request_tx, server_events, stop_rx).await.unwrap();
        });

        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{address}/")).await.unwrap();
        client
            .send(Message::Text(serde_json::json!({"op":"get_status"}).to_string().into()))
            .await
            .unwrap();
        let response: Value = serde_json::from_str(client.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(response["ok"], false);
        assert_eq!(response["error"], "auth_required");
        assert!(request_rx.try_recv().is_err(), "unauthenticated data must not reach UI dispatch");

        let _ = client.close(None).await;
        server_task.await.unwrap();
    }

    #[test]
    fn sending_is_draft_unless_explicitly_confirmed() {
        assert!(draft_requested(&serde_json::json!({"op":"send_im"})));
        assert!(draft_requested(&serde_json::json!({"op":"say","draft":true})));
        assert!(!draft_requested(&serde_json::json!({"op":"reply_im","draft":false})));
        assert!(draft_requested(&serde_json::json!({"op":"say","draft":"false"})));
    }
}
