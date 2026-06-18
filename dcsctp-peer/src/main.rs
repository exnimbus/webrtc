use dcsctp::api::{
    DcSctpSocket, Message, Options, PpId, SendOptions, SocketEvent, SocketState, SocketTime,
    StreamId,
};
use serde::{Deserialize, Serialize};
use std::env;
use std::io::ErrorKind;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::thread;
use std::time::{Duration, Instant};
use tiny_http::{Header, Method, Request, Response, Server, StatusCode};

const PPID_BINARY: u32 = 53;

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResetRequest {
    bind_address: Option<String>,
    channel_count: Option<usize>,
    max_message_size: Option<usize>,
    max_receiver_window_buffer_size: Option<usize>,
    max_send_buffer_size: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectRequest {
    active: bool,
    remote_address: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendRequest {
    buffer_poll_ms: u64,
    bytes: usize,
    chunk_bytes: usize,
    high_water: usize,
    low_water: usize,
    ordered: bool,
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

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResetResponse {
    status: String,
    udp_address: String,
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
    channel_count: usize,
    connected: bool,
    created_at: Instant,
    received_bytes: usize,
    received_messages: usize,
    remote: Option<SocketAddr>,
    socket: Option<Box<dyn DcSctpSocket>>,
    udp: Option<UdpSocket>,
}

impl Peer {
    fn new() -> Self {
        Self {
            channel_count: 1,
            connected: false,
            created_at: Instant::now(),
            received_bytes: 0,
            received_messages: 0,
            remote: None,
            socket: None,
            udp: None,
        }
    }

    fn reset(&mut self, req: ResetRequest) -> Result<ResetResponse, String> {
        self.channel_count = req.channel_count.unwrap_or(1).max(1);
        self.connected = false;
        self.created_at = Instant::now();
        self.received_bytes = 0;
        self.received_messages = 0;
        self.remote = None;

        let bind_address = req.bind_address.unwrap_or_else(|| "127.0.0.1:0".to_string());
        let udp = UdpSocket::bind(&bind_address).map_err(|err| err.to_string())?;
        udp.set_nonblocking(true).map_err(|err| err.to_string())?;
        let local_addr = udp.local_addr().map_err(|err| err.to_string())?;

        let mut options = Options::default();
        options.heartbeat_interval = Duration::ZERO;
        options.max_message_size = req.max_message_size.unwrap_or(1024 * 1024);
        options.max_receiver_window_buffer_size =
            req.max_receiver_window_buffer_size.unwrap_or(64 * 1024 * 1024);
        options.max_send_buffer_size = req.max_send_buffer_size.unwrap_or(64 * 1024 * 1024);
        options.per_stream_send_queue_limit = options.max_send_buffer_size;
        options.total_buffered_amount_low_threshold = options.max_send_buffer_size / 2;

        self.udp = Some(udp);
        self.socket = Some(dcsctp::new_socket("dcsctp-peer", &options));

        Ok(ResetResponse { status: "ok".to_string(), udp_address: local_addr.to_string() })
    }

    fn connect(&mut self, req: ConnectRequest) -> Result<(), String> {
        let remote = req
            .remote_address
            .to_socket_addrs()
            .map_err(|err| err.to_string())?
            .next()
            .ok_or_else(|| "remote address did not resolve".to_string())?;
        self.remote = Some(remote);
        if req.active {
            self.socket_mut()?.connect();
        } else {
            return Ok(());
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            self.pump()?;
            if self.connected || self.socket_ref()?.state() == SocketState::Connected {
                self.connected = true;
                return Ok(());
            }
            thread::sleep(Duration::from_millis(2));
        }
        Err("timed out waiting for dcSCTP connection".to_string())
    }

    fn warmup(&mut self, req: WarmupRequest) -> Result<(), String> {
        if req.packets == 0 || req.bytes == 0 {
            return Ok(());
        }
        let payload = vec![0u8; req.bytes];
        for index in 0..req.packets {
            self.send_one(index, payload.clone(), true)?;
            self.pump()?;
        }
        self.wait_for_drain(20, Duration::from_secs(30))?;
        Ok(())
    }

    fn send(&mut self, req: SendRequest) -> Result<SenderResult, String> {
        let started_at = Instant::now();
        let chunk_bytes = req.chunk_bytes.max(1);
        let mut chunk = vec![0u8; chunk_bytes];
        for (index, byte) in chunk.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let mut sent_bytes = 0usize;
        let mut send_calls = 0usize;
        let mut max_buffered_amount = self.max_buffered_amount();
        let mut max_total_buffered_amount = self.total_buffered_amount();
        let mut max_buffered_over_high_water = 0usize;
        let mut waits = 0usize;
        let mut wait_ms = 0u128;
        let mut next_channel = 0usize;

        while sent_bytes < req.bytes {
            let next_bytes = chunk_bytes.min(req.bytes - sent_bytes);
            let stream_id = StreamId((next_channel % self.channel_count) as u16);
            next_channel = (next_channel + 1) % self.channel_count;

            if self.buffered_amount(stream_id) + next_bytes > req.high_water {
                waits += 1;
                let wait_started = Instant::now();
                while self.buffered_amount(stream_id) > req.low_water {
                    self.pump()?;
                    observe_buffers(
                        self,
                        req.high_water,
                        &mut max_buffered_amount,
                        &mut max_total_buffered_amount,
                        &mut max_buffered_over_high_water,
                    );
                    thread::sleep(Duration::from_millis(req.buffer_poll_ms.max(1)));
                }
                wait_ms += wait_started.elapsed().as_millis();
            }

            observe_buffers(
                self,
                req.high_water,
                &mut max_buffered_amount,
                &mut max_total_buffered_amount,
                &mut max_buffered_over_high_water,
            );
            self.send_one_on_stream(stream_id, chunk[..next_bytes].to_vec(), req.ordered)?;
            sent_bytes += next_bytes;
            send_calls += 1;
            self.pump()?;
            observe_buffers(
                self,
                req.high_water,
                &mut max_buffered_amount,
                &mut max_total_buffered_amount,
                &mut max_buffered_over_high_water,
            );
        }

        let drain_started = Instant::now();
        self.wait_for_drain(req.buffer_poll_ms.max(1), Duration::from_secs(120))?;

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

    fn wait_for_bytes(&mut self, target_bytes: usize) -> Result<ReceiverResult, String> {
        let started_at = Instant::now();
        let start_bytes = self.received_bytes;
        let start_messages = self.received_messages;
        let target = start_bytes + target_bytes;
        let deadline = Instant::now() + Duration::from_secs(600);
        while self.received_bytes < target {
            if Instant::now() > deadline {
                return Err("timed out waiting for received bytes".to_string());
            }
            self.pump()?;
            thread::sleep(Duration::from_millis(1));
        }
        Ok(ReceiverResult {
            bytes: self.received_bytes - start_bytes,
            elapsed_ms: started_at.elapsed().as_millis(),
            messages: self.received_messages - start_messages,
        })
    }

    fn pump(&mut self) -> Result<(), String> {
        if self.socket.is_none() || self.udp.is_none() {
            return Ok(());
        }
        let now = SocketTime::zero() + self.created_at.elapsed();
        self.socket_mut()?.advance_time(now);

        let mut buf = [0u8; 65536];
        loop {
            let recv = self.udp_ref()?.recv_from(&mut buf);
            match recv {
                Ok((len, _)) => {
                    self.socket_mut()?.handle_input(&buf[..len]);
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) => return Err(err.to_string()),
            }
        }

        while let Some(event) = self.socket_mut()?.poll_event() {
            match event {
                SocketEvent::SendPacket(packet) => {
                    if let Some(remote) = self.remote {
                        self.udp_ref()?.send_to(&packet, remote).map_err(|err| err.to_string())?;
                    }
                }
                SocketEvent::OnConnected() => {
                    self.connected = true;
                }
                SocketEvent::OnAborted(_, reason) => return Err(format!("dcSCTP aborted: {reason}")),
                SocketEvent::OnError(_, _) => {}
                _ => {}
            }
        }

        while let Some(message) = self.socket_mut()?.get_next_message() {
            self.received_bytes += message.payload.len();
            self.received_messages += 1;
        }
        Ok(())
    }

    fn send_one(&mut self, index: usize, payload: Vec<u8>, ordered: bool) -> Result<(), String> {
        self.send_one_on_stream(StreamId((index % self.channel_count) as u16), payload, ordered)
    }

    fn send_one_on_stream(
        &mut self,
        stream_id: StreamId,
        payload: Vec<u8>,
        ordered: bool,
    ) -> Result<(), String> {
        let options = SendOptions { unordered: !ordered, ..SendOptions::default() };
        self.socket_mut()?
            .send(Message::new(stream_id, PpId(PPID_BINARY), payload), &options)
            .map_err(|err| format!("{err:?}"))
    }

    fn wait_for_drain(&mut self, poll_ms: u64, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        while self.total_buffered_amount() > 0 {
            if Instant::now() > deadline {
                return Err("timed out waiting for dcSCTP send buffer drain".to_string());
            }
            self.pump()?;
            thread::sleep(Duration::from_millis(poll_ms.max(1)));
        }
        Ok(())
    }

    fn max_buffered_amount(&self) -> usize {
        (0..self.channel_count)
            .map(|index| self.buffered_amount(StreamId(index as u16)))
            .max()
            .unwrap_or(0)
    }

    fn total_buffered_amount(&self) -> usize {
        (0..self.channel_count)
            .map(|index| self.buffered_amount(StreamId(index as u16)))
            .sum()
    }

    fn buffered_amount(&self, stream_id: StreamId) -> usize {
        self.socket.as_ref().map(|socket| socket.buffered_amount(stream_id)).unwrap_or(0)
    }

    fn socket_ref(&self) -> Result<&(dyn DcSctpSocket + '_), String> {
        self.socket.as_deref().ok_or_else(|| "dcSCTP socket is not initialized".to_string())
    }

    fn socket_mut(&mut self) -> Result<&mut (dyn DcSctpSocket + '_), String> {
        match self.socket.as_deref_mut() {
            Some(socket) => Ok(socket),
            None => Err("dcSCTP socket is not initialized".to_string()),
        }
    }

    fn udp_ref(&self) -> Result<&UdpSocket, String> {
        self.udp.as_ref().ok_or_else(|| "UDP socket is not initialized".to_string())
    }
}

fn observe_buffers(
    peer: &Peer,
    high_water: usize,
    max_buffered_amount: &mut usize,
    max_total_buffered_amount: &mut usize,
    max_buffered_over_high_water: &mut usize,
) {
    let max_buffered = peer.max_buffered_amount();
    let total_buffered = peer.total_buffered_amount();
    *max_buffered_amount = (*max_buffered_amount).max(max_buffered);
    *max_total_buffered_amount = (*max_total_buffered_amount).max(total_buffered);
    *max_buffered_over_high_water =
        (*max_buffered_over_high_water).max(max_buffered.saturating_sub(high_water));
}

fn main() -> Result<(), String> {
    let addr = env::args()
        .skip_while(|arg| arg != "--addr")
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:0".to_string());
    let server = Server::http(&addr).map_err(|err| err.to_string())?;
    eprintln!("dcsctp-peer listening on {}", server.server_addr());
    let mut peer = Peer::new();
    loop {
        peer.pump()?;
        match server.recv_timeout(Duration::from_millis(5)).map_err(|err| err.to_string())? {
            Some(request) => handle_request(&mut peer, request)?,
            None => {}
        }
    }
}

fn handle_request(peer: &mut Peer, mut request: Request) -> Result<(), String> {
    let path = request.url().to_string();
    let method = request.method().clone();
    let response = match (method, path.as_str()) {
        (Method::Get, "/health") => json_response(&serde_json::json!({ "status": "ok" })),
        (Method::Get, "/state") => json_response(&serde_json::json!({
            "connected": peer.connected,
            "receivedBytes": peer.received_bytes,
            "receivedMessages": peer.received_messages,
            "state": format!("{:?}", peer.socket.as_ref().map(|socket| socket.state())),
        })),
        (Method::Post, "/reset") => match read_json::<ResetRequest>(&mut request).and_then(|body| peer.reset(body)) {
            Ok(value) => json_response(&value),
            Err(err) => error_response(err),
        },
        (Method::Post, "/connect") => match read_json::<ConnectRequest>(&mut request).and_then(|body| peer.connect(body)) {
            Ok(()) => json_response(&serde_json::json!({ "status": "ok" })),
            Err(err) => error_response(err),
        },
        (Method::Post, "/warmup") => match read_json::<WarmupRequest>(&mut request).and_then(|body| peer.warmup(body)) {
            Ok(()) => json_response(&serde_json::json!({ "status": "ok" })),
            Err(err) => error_response(err),
        },
        (Method::Post, "/send") => match read_json::<SendRequest>(&mut request).and_then(|body| peer.send(body)) {
            Ok(value) => json_response(&value),
            Err(err) => error_response(err),
        },
        (Method::Post, "/wait") => match read_json::<WaitRequest>(&mut request).and_then(|body| peer.wait_for_bytes(body.bytes)) {
            Ok(value) => json_response(&value),
            Err(err) => error_response(err),
        },
        _ => Response::from_string("not found").with_status_code(StatusCode(404)),
    };
    request.respond(response).map_err(|err| err.to_string())
}

fn read_json<T: for<'de> Deserialize<'de>>(request: &mut Request) -> Result<T, String> {
    let mut body = String::new();
    request.as_reader().read_to_string(&mut body).map_err(|err| err.to_string())?;
    serde_json::from_str(&body).map_err(|err| err.to_string())
}

fn json_response<T: Serialize>(value: &T) -> Response<std::io::Cursor<Vec<u8>>> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    Response::from_data(body).with_header(
        Header::from_bytes(&b"content-type"[..], &b"application/json"[..]).unwrap(),
    )
}

fn error_response(message: String) -> Response<std::io::Cursor<Vec<u8>>> {
    Response::from_string(message).with_status_code(StatusCode(500))
}
