use iroh::{
    Endpoint, EndpointAddr, RelayMode, SecretKey, TransportAddr,
    endpoint::{Connection, QuicTransportConfig, presets},
};
use serde::{Deserialize, Serialize};
use std::{
    env,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Instant,
};
use tiny_http::{Header, Method, Response, Server, StatusCode};
use tokio::{
    io::AsyncWriteExt,
    runtime::Runtime,
    sync::Mutex,
    time::{Duration, sleep, timeout},
};

const ALPN: &[u8] = b"webrtc-performance-tests/iroh/1";

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResetRequest {
    bind_address: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectRequest {
    remote: IrohPeerAddress,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendRequest {
    buffer_poll_ms: u64,
    bytes: usize,
    chunk_bytes: usize,
    high_water: usize,
    low_water: usize,
    streams: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WarmupRequest {
    bytes: usize,
    packets: usize,
}

#[derive(Deserialize)]
struct WaitRequest {
    bytes: usize,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct IrohPeerAddress {
    addrs: Vec<String>,
    endpoint_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResetResponse {
    address: IrohPeerAddress,
    status: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SenderResult {
    bytes: usize,
    drain_wait_ms: u128,
    elapsed_ms: u128,
    max_buffered_amount: usize,
    max_buffered_over_high_water: usize,
    max_total_buffered_amount: usize,
    send_calls: usize,
    wait_ms: u128,
    waits: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReceiverResult {
    bytes: usize,
    elapsed_ms: u128,
    messages: usize,
}

struct Peer {
    connection: Option<Connection>,
    created_at: Instant,
    endpoint: Option<Endpoint>,
    received_bytes: Arc<Mutex<usize>>,
    received_messages: Arc<Mutex<usize>>,
}

impl Peer {
    fn new() -> Self {
        Self {
            connection: None,
            created_at: Instant::now(),
            endpoint: None,
            received_bytes: Arc::new(Mutex::new(0)),
            received_messages: Arc::new(Mutex::new(0)),
        }
    }

    async fn reset(&mut self, req: ResetRequest) -> Result<ResetResponse, String> {
        if let Some(endpoint) = self.endpoint.take() {
            endpoint.close().await;
        }
        self.connection = None;
        self.created_at = Instant::now();
        *self.received_bytes.lock().await = 0;
        *self.received_messages.lock().await = 0;

        let bind_address = req.bind_address.unwrap_or_else(|| "127.0.0.1:0".to_string());
        let bind_addr: SocketAddr = bind_address.parse::<SocketAddr>().map_err(|err| err.to_string())?;
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(SecretKey::generate())
            .alpns(vec![ALPN.to_vec()])
            .relay_mode(RelayMode::Disabled)
            .transport_config(
                QuicTransportConfig::builder()
                    .send_observed_address_reports(false)
                    .receive_observed_address_reports(false)
                    .build(),
            )
            .bind_addr(bind_addr)
            .map_err(|err| err.to_string())?
            .bind()
            .await
            .map_err(|err| err.to_string())?;

        let endpoint_addr = endpoint.addr();
        let addrs = endpoint_addr
            .ip_addrs()
            .map(|addr| addr.to_string())
            .collect::<Vec<_>>();
        let id = endpoint.id().to_string();

        self.spawn_accept_loop(endpoint.clone());
        self.endpoint = Some(endpoint);

        Ok(ResetResponse {
            address: IrohPeerAddress { addrs, endpoint_id: id },
            status: "ok".to_string(),
        })
    }

    async fn connect(&mut self, req: ConnectRequest) -> Result<(), String> {
        let endpoint = self.endpoint_ref()?;
        let remote = parse_peer_address(req.remote)?;
        let conn = timeout(Duration::from_secs(30), endpoint.connect(remote, ALPN))
            .await
            .map_err(|_| "timed out waiting for Iroh connection".to_string())?
            .map_err(|err| err.to_string())?;
        self.connection = Some(conn);
        Ok(())
    }

    async fn warmup(&mut self, req: WarmupRequest) -> Result<(), String> {
        if req.packets == 0 || req.bytes == 0 {
            return Ok(());
        }
        let conn = self.connection_ref()?;
        let payload = vec![0u8; req.bytes];
        for _ in 0..req.packets {
            let mut send = conn.open_uni().await.map_err(|err| err.to_string())?;
            send.write_all(&payload).await.map_err(|err| err.to_string())?;
            send.finish().map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    async fn send(&mut self, req: SendRequest) -> Result<SenderResult, String> {
        let started_at = Instant::now();
        let conn = self.connection_ref()?;
        let chunk_bytes = req.chunk_bytes.max(1);
        let mut chunk = vec![0u8; chunk_bytes];
        for (index, byte) in chunk.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }

        let stream_count = req.streams.max(1);
        let mut streams = Vec::with_capacity(stream_count);
        for _ in 0..stream_count {
            streams.push(conn.open_uni().await.map_err(|err| err.to_string())?);
        }

        let mut buffered = vec![0usize; stream_count];
        let mut sent_bytes = 0usize;
        let mut send_calls = 0usize;
        let mut max_buffered_amount = 0usize;
        let mut max_total_buffered_amount = 0usize;
        let mut max_buffered_over_high_water = 0usize;
        let mut waits = 0usize;
        let mut wait_ms = 0u128;
        let mut next_stream = 0usize;

        while sent_bytes < req.bytes {
            let next_bytes = chunk_bytes.min(req.bytes - sent_bytes);
            let stream_index = next_stream % stream_count;
            next_stream += 1;

            if buffered[stream_index] + next_bytes > req.high_water {
                waits += 1;
                let wait_started = Instant::now();
                streams[stream_index].flush().await.map_err(|err| err.to_string())?;
                buffered[stream_index] = 0;
                if req.buffer_poll_ms > 0 {
                    sleep(Duration::from_millis(req.buffer_poll_ms)).await;
                }
                wait_ms += wait_started.elapsed().as_millis();
            }

            streams[stream_index]
                .write_all(&chunk[..next_bytes])
                .await
                .map_err(|err| err.to_string())?;
            buffered[stream_index] += next_bytes;
            sent_bytes += next_bytes;
            send_calls += 1;

            let total_buffered: usize = buffered.iter().sum();
            max_buffered_amount = max_buffered_amount.max(buffered[stream_index]);
            max_total_buffered_amount = max_total_buffered_amount.max(total_buffered);
            max_buffered_over_high_water =
                max_buffered_over_high_water.max(buffered[stream_index].saturating_sub(req.high_water));

            if buffered[stream_index] <= req.low_water {
                continue;
            }
        }

        let drain_started = Instant::now();
        for mut stream in streams {
            stream.flush().await.map_err(|err| err.to_string())?;
            stream.finish().map_err(|err| err.to_string())?;
        }

        Ok(SenderResult {
            bytes: sent_bytes,
            drain_wait_ms: drain_started.elapsed().as_millis(),
            elapsed_ms: started_at.elapsed().as_millis(),
            max_buffered_amount,
            max_buffered_over_high_water,
            max_total_buffered_amount,
            send_calls,
            wait_ms,
            waits,
        })
    }

    async fn wait_for_bytes(&mut self, target_bytes: usize) -> Result<ReceiverResult, String> {
        let started_at = Instant::now();
        let start_bytes = *self.received_bytes.lock().await;
        let start_messages = *self.received_messages.lock().await;
        let target = start_bytes + target_bytes;
        let deadline = Instant::now() + Duration::from_secs(600);
        loop {
            let current = *self.received_bytes.lock().await;
            if current >= target {
                let messages = *self.received_messages.lock().await - start_messages;
                return Ok(ReceiverResult {
                    bytes: current - start_bytes,
                    elapsed_ms: started_at.elapsed().as_millis(),
                    messages,
                });
            }
            if Instant::now() > deadline {
                return Err("timed out waiting for received bytes".to_string());
            }
            sleep(Duration::from_millis(1)).await;
        }
    }

    fn spawn_accept_loop(&self, endpoint: Endpoint) {
        let received_bytes = self.received_bytes.clone();
        let received_messages = self.received_messages.clone();
        tokio::spawn(async move {
            while let Some(connecting) = endpoint.accept().await {
                let received_bytes = received_bytes.clone();
                let received_messages = received_messages.clone();
                tokio::spawn(async move {
                    let Ok(accepting) = connecting.accept().map_err(|err| err.to_string()) else {
                        return;
                    };
                    let Ok(conn) = accepting.await.map_err(|err| err.to_string()) else {
                        return;
                    };
                    while let Ok(mut recv) = conn.accept_uni().await {
                        let received_bytes = received_bytes.clone();
                        let received_messages = received_messages.clone();
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 64 * 1024];
                            loop {
                                match recv.read(&mut buf).await {
                                    Ok(Some(0)) => continue,
                                    Ok(Some(n)) => {
                                        *received_bytes.lock().await += n;
                                    }
                                    Ok(None) => {
                                        *received_messages.lock().await += 1;
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                        });
                    }
                });
            }
        });
    }

    fn endpoint_ref(&self) -> Result<&Endpoint, String> {
        self.endpoint.as_ref().ok_or_else(|| "peer has not been reset".to_string())
    }

    fn connection_ref(&self) -> Result<&Connection, String> {
        self.connection.as_ref().ok_or_else(|| "peer is not connected".to_string())
    }
}

fn parse_peer_address(address: IrohPeerAddress) -> Result<EndpointAddr, String> {
    let endpoint_id = address
        .endpoint_id
        .parse()
        .map_err(|err| format!("invalid endpoint id: {err}"))?;
    let addrs = address
        .addrs
        .into_iter()
        .map(|addr| {
            addr.parse::<SocketAddr>()
                .map(TransportAddr::Ip)
                .map_err(|err| format!("invalid Iroh direct address: {err}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(EndpointAddr::from_parts(endpoint_id, addrs))
}

fn rewrite_bind_addrs(address: &mut IrohPeerAddress, advertised_ip: Option<IpAddr>) {
    let Some(ip) = advertised_ip else {
        return;
    };
    for addr in &mut address.addrs {
        if let Ok(parsed) = addr.parse::<SocketAddr>() {
            if parsed.ip().is_unspecified() || parsed.ip().is_loopback() {
                *addr = SocketAddr::new(ip, parsed.port()).to_string();
            }
        }
    }
}

fn json_response<T: Serialize>(value: &T) -> Response<std::io::Cursor<Vec<u8>>> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    Response::from_data(body).with_header(
        Header::from_bytes(&b"content-type"[..], &b"application/json"[..]).expect("valid header"),
    )
}

fn error_response(status: u16, message: String) -> Response<std::io::Cursor<Vec<u8>>> {
    json_response(&serde_json::json!({ "error": message })).with_status_code(StatusCode(status))
}

async fn handle_request(
    peer: Arc<Mutex<Peer>>,
    method: Method,
    url: String,
    body: String,
    advertised_ip: Option<IpAddr>,
) -> Response<std::io::Cursor<Vec<u8>>> {
    match (method, url.as_str()) {
        (Method::Get, "/health") => json_response(&serde_json::json!({ "status": "ok" })),
        (Method::Post, "/reset") => {
            let req = match serde_json::from_str::<ResetRequest>(&body).map_err(|err| err.to_string()) {
                Ok(req) => req,
                Err(err) => return error_response(400, err),
            };
            match peer.lock().await.reset(req).await {
                Ok(mut response) => {
                    rewrite_bind_addrs(&mut response.address, advertised_ip);
                    json_response(&response)
                }
                Err(err) => error_response(500, err),
            }
        }
        (Method::Post, "/connect") => {
            let req = match serde_json::from_str::<ConnectRequest>(&body).map_err(|err| err.to_string()) {
                Ok(req) => req,
                Err(err) => return error_response(400, err),
            };
            match peer.lock().await.connect(req).await {
                Ok(()) => json_response(&serde_json::json!({ "status": "ok" })),
                Err(err) => error_response(500, err),
            }
        }
        (Method::Post, "/warmup") => {
            let req = match serde_json::from_str::<WarmupRequest>(&body).map_err(|err| err.to_string()) {
                Ok(req) => req,
                Err(err) => return error_response(400, err),
            };
            match peer.lock().await.warmup(req).await {
                Ok(()) => json_response(&serde_json::json!({ "status": "ok" })),
                Err(err) => error_response(500, err),
            }
        }
        (Method::Post, "/send") => {
            let req = match serde_json::from_str::<SendRequest>(&body).map_err(|err| err.to_string()) {
                Ok(req) => req,
                Err(err) => return error_response(400, err),
            };
            match peer.lock().await.send(req).await {
                Ok(result) => json_response(&result),
                Err(err) => error_response(500, err),
            }
        }
        (Method::Post, "/wait") => {
            let req = match serde_json::from_str::<WaitRequest>(&body).map_err(|err| err.to_string()) {
                Ok(req) => req,
                Err(err) => return error_response(400, err),
            };
            match peer.lock().await.wait_for_bytes(req.bytes).await {
                Ok(result) => json_response(&result),
                Err(err) => error_response(500, err),
            }
        }
        _ => error_response(404, "not found".to_string()),
    }
}

fn parse_args() -> (String, Option<IpAddr>) {
    let mut addr = "127.0.0.1:8080".to_string();
    let mut advertised_ip = None;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => {
                if let Some(value) = args.next() {
                    addr = value;
                }
            }
            "--advertised-ip" => {
                if let Some(value) = args.next() {
                    advertised_ip = value.parse::<IpAddr>().ok();
                }
            }
            _ => {}
        }
    }
    (addr, advertised_ip)
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (addr, advertised_ip) = parse_args();
    let rt = Runtime::new()?;
    let peer = Arc::new(Mutex::new(Peer::new()));
    let server = Server::http(&addr)?;
    for mut request in server.incoming_requests() {
        let peer = peer.clone();
        let method = request.method().clone();
        let url = request.url().to_string();
        let mut body = String::new();
        let response = match request.as_reader().read_to_string(&mut body) {
            Ok(_) => rt.block_on(handle_request(peer, method, url, body, advertised_ip)),
            Err(err) => error_response(400, err.to_string()),
        };
        let _ = request.respond(response);
    }
    Ok(())
}
