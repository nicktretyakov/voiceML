use tokio::sync::{mpsc, Mutex};
use log::{info, error, debug, warn};
use std::net::{UdpSocket, SocketAddr};
use std::sync::Arc;
use std::collections::HashMap;
use cpal::{
    traits::{DeviceTrait, HostTrait, StreamTrait},
    Device, SampleFormat, Stream, SupportedStreamConfig,
};
use ringbuf::{HeapRb, Rb};
use opus::{Decoder, Encoder, Channels, Application};
use rtp_rs::{RtpPacket, RtpHeader};
use tokio::task::JoinHandle;
use async_channel::{Sender, Receiver};
use uuid::Uuid;

// RSIP specific imports for 0.4.0
use rsip::{
    self,
    headers::{
        CallId, Contact, ContentLength, ContentType, Cseq, From, MaxForwards, To, Via,
        UserAgent, Allow, Supported, Expires,
    },
    message::{self, Request, Response},
    prelude::*,
    uri::{self, Uri},
    Method, StatusCode, Version,
};
use rsip_transport::{self, Transport, TransportEvent, TransportType};
use std::str::FromStr;

const SIP_SERVER_ADDR: &str = "127.0.0.1:5060";
const LOCAL_SIP_ADDR: &str = "127.0.0.1:5061";
const LOCAL_RTP_BASE_PORT: u16 = 8000;

// Audio configuration
const SAMPLE_RATE: u32 = 48000;
const CHANNELS: u16 = 1;
const FRAME_SIZE_MS: u32 = 20;
const SAMPLES_PER_FRAME: usize = (SAMPLE_RATE / 1000 * FRAME_SIZE_MS) as usize;

// DTMF configuration
const DTMF_PAYLOAD_TYPE: u8 = 101; // RFC 4733 payload type
const DTMF_CLOCK_RATE: u32 = 8000; // RFC 4733 clock rate

// --- SDP Structures (unchanged from previous response) ---

#[derive(Debug, Clone, Default)]
pub struct SdpMediaDescription {
    pub media_type: String,
    pub port: u16,
    pub protocol: String,
    pub formats: Vec<u8>,
    pub attributes: HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct SdpSession {
    pub version: u8,
    pub origin: String,
    pub session_name: String,
    pub connection_info: String,
    pub time_description: String,
    pub media_descriptions: Vec<SdpMediaDescription>,
}

impl SdpSession {
    pub fn parse(sdp_str: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let mut session = SdpSession::default();
        let mut current_media: Option<SdpMediaDescription> = None;

        for line in sdp_str.lines() {
            if line.is_empty() { continue; }
            let (key, value) = line.split_at(line.find('=').ok_or("Invalid SDP line: no '='")?);
            let value = &value[1..];

            match key {
                "v" => session.version = value.parse()?,
                "o" => session.origin = value.to_string(),
                "s" => session.session_name = value.to_string(),
                "c" => session.connection_info = value.to_string(),
                "t" => session.time_description = value.to_string(),
                "m" => {
                    if let Some(media) = current_media.take() {
                        session.media_descriptions.push(media);
                    }
                    let parts: Vec<&str> = value.split_whitespace().collect();
                    if parts.len() < 4 {
                        return Err("Invalid 'm=' line".into());
                    }
                    let media_type = parts[0].to_string();
                    let port = parts[1].parse()?;
                    let protocol = parts[2].to_string();
                    let formats: Vec<u8> = parts[3..].iter().filter_map(|s| s.parse().ok()).collect();
                    current_media = Some(SdpMediaDescription {
                        media_type,
                        port,
                        protocol,
                        formats,
                        attributes: HashMap::new(),
                    });
                },
                "a" => {
                    if let Some(media) = current_media.as_mut() {
                        if let Some(colon_idx) = value.find(':') {
                            let attr_key = value[..colon_idx].to_string();
                            let attr_value = value[colon_idx + 1..].to_string();
                            media.attributes.insert(attr_key, attr_value);
                        } else {
                            media.attributes.insert(value.to_string(), "".to_string());
                        }
                    } else {
                        warn!("Session-level attribute '{}' not parsed.", line);
                    }
                },
                _ => debug!("Unhandled SDP line: {}", line),
            }
        }
        if let Some(media) = current_media.take() {
            session.media_descriptions.push(media);
        }
        Ok(session)
    }

    pub fn generate(&self) -> String {
        let mut sdp = String::new();
        sdp.push_str(&format!("v={}\r\n", self.version));
        sdp.push_str(&format!("o={}\r\n", self.origin));
        sdp.push_str(&format!("s={}\r\n", self.session_name));
        sdp.push_str(&format!("c={}\r\n", self.connection_info));
        sdp.push_str(&format!("t={}\r\n", self.time_description));

        for media in &self.media_descriptions {
            sdp.push_str(&format!(
                "m={} {} {} {}\r\n",
                media.media_type,
                media.port,
                media.protocol,
                media.formats.iter().map(|f| f.to_string()).collect::<Vec<String>>().join(" ")
            ));
            for (key, value) in &media.attributes {
                if value.is_empty() {
                    sdp.push_str(&format!("a={}\r\n", key));
                } else {
                    sdp.push_str(&format!("a={}:{}\r\n", key, value));
                }
            }
        }
        sdp
    }
}

// --- Audio Stream Management (unchanged from previous response) ---

struct AudioStreams {
    _input_stream: Stream,
    _output_stream: Stream,
}

fn find_supported_config(device: &Device, is_input: bool) -> Result<SupportedStreamConfig, String> {
    let configs = if is_input {
        device.supported_input_configs()
    } else {
        device.supported_output_configs()
    };

    let mut supported_config = None;
    for config in configs.map_err(|e| format!("Error getting supported configs: {}", e))? {
        if config.channels() == CHANNELS && config.sample_format() == SampleFormat::F32 {
            if config.min_sample_rate().0 <= SAMPLE_RATE && config.max_sample_rate().0 >= SAMPLE_RATE {
                supported_config = Some(config.with_sample_rate(cpal::SampleRate(SAMPLE_RATE)));
                break;
            }
        }
    }
    supported_config.ok_or_else(|| "No suitable audio configuration found.".to_string())
}

async fn init_audio_streams(
    input_producer: ringbuf::Producer<f32>,
    output_consumer: ringbuf::Consumer<f32>,
) -> Result<AudioStreams, Box<dyn std::error::Error>> {
    let host = cpal::default_host();

    let input_device = host
        .default_input_device()
        .ok_or("No default input device found")?;
    let output_device = host
        .default_output_device()
        .ok_or("No default output device found")?;

    info!("Using input device: {}", input_device.name()?);
    info!("Using output device: {}", output_device.name()?);

    let input_config = find_supported_config(&input_device, true)?;
    let output_config = find_supported_config(&output_device, false)?;

    info!("Input config: {:?}", input_config);
    info!("Output config: {:?}", output_config);

    let input_stream = input_device.build_input_stream(
        &input_config.into(),
        move |data: &[f32], _: &cpal::InputCallbackInfo| {
            let mut producer = input_producer.clone();
            producer.push_slice(data);
        },
        |err| error!("An error occurred on the input audio stream: {}", err),
        None,
    )?;

    let output_stream = output_device.build_output_stream(
        &output_config.into(),
        move |data: &mut [f32], _: &cpal::OutputCallbackInfo| {
            let mut consumer = output_consumer.clone();
            let read_len = consumer.pop_slice(data);
            data[read_len..].iter_mut().for_each(|s| *s = 0.0);
        },
        |err| error!("An error occurred on the output audio stream: {}", err),
        None,
    )?;

    input_stream.play()?;
    output_stream.play()?;

    info!("Audio streams initialized and started.");
    Ok(AudioStreams {
        _input_stream: input_stream,
        _output_stream: output_stream,
    })
}

// --- DTMF Event Structure (unchanged) ---

#[derive(Debug, Clone)]
pub struct DtmfEvent {
    pub digit: u8,
    pub duration_ms: u16,
    pub end_of_event: bool,
}

impl DtmfEvent {
    fn char_to_event_code(c: char) -> Option<u8> {
        match c {
            '0'..='9' => Some(c as u8 - b'0'),
            '*' => Some(10),
            '#' => Some(11),
            'A' => Some(12),
            'B' => Some(13),
            'C' => Some(14),
            'D' => Some(15),
            _ => None,
        }
    }

    fn event_code_to_char(code: u8) -> Option<char> {
        match code {
            0..=9 => Some((b'0' + code) as char),
            10 => Some('*'),
            11 => Some('#'),
            12 => Some('A'),
            13 => Some('B'),
            14 => Some('C'),
            15 => Some('D'),
            _ => None,
        }
    }
}

// --- Call Management Structures ---

struct Call {
    call_id: String,
    remote_uri: Uri,
    local_rtp_port: u16,
    remote_rtp_addr: SocketAddr,
    encoder: Arc<Mutex<Encoder>>,
    decoder: Arc<Mutex<Decoder>>,
    rtp_socket: Arc<UdpSocket>,
    audio_input_rx: mpsc::Receiver<Vec<i16>>,
    audio_output_tx: Sender<Vec<i16>>,
    dtmf_tx: mpsc::Sender<DtmfEvent>,
    _rtp_send_handle: JoinHandle<()>,
    _rtp_recv_handle: JoinHandle<()>,
}

struct CallManager {
    calls: Arc<Mutex<HashMap<String, Arc<Call>>>>, // Key: Call-ID
    next_rtp_port: Arc<Mutex<u16>>, // For assigning unique RTP ports
    // Channels for global audio distribution/mixing
    global_audio_input_rx: Arc<Mutex<ringbuf::Consumer<f32>>>, // From cpal input
    global_audio_output_tx: Arc<Mutex<ringbuf::Producer<f32>>>, // To cpal output
    mixer_input_tx: Sender<Vec<i16>>, // From all rtp_recv_tasks to mixer (async_channel)
    mixer_input_rx: Receiver<Vec<i16>>, // Mixer's receiver (async_channel)
}

impl CallManager {
    fn new(
        global_audio_input_rx: ringbuf::Consumer<f32>,
        global_audio_output_tx: ringbuf::Producer<f32>,
    ) -> Arc<Self> {
        let (mixer_input_tx, mixer_input_rx) = async_channel::unbounded();
        Arc::new(CallManager {
            calls: Arc::new(Mutex::new(HashMap::new())),
            next_rtp_port: Arc::new(Mutex::new(LOCAL_RTP_BASE_PORT)),
            global_audio_input_rx: Arc::new(Mutex::new(global_audio_input_rx)),
            global_audio_output_tx: Arc::new(Mutex::new(global_audio_output_tx)),
            mixer_input_tx,
            mixer_input_rx,
        })
    }

    async fn get_next_rtp_port(&self) -> u16 {
        let mut port = self.next_rtp_port.lock().await;
        let current_port = *port;
        *port += 2; // RTP and RTCP usually use consecutive ports, so increment by 2
        current_port
    }

    async fn add_call(&self, call: Arc<Call>) {
        let mut calls = self.calls.lock().await;
        calls.insert(call.call_id.clone(), call);
    }

    async fn remove_call(&self, call_id: &str) {
        let mut calls = self.calls.lock().await;
        if let Some(call) = calls.remove(call_id) {
            info!("Call {} removed from manager.", call_id);
        }
    }
}

// --- Global Audio Processing Tasks (unchanged) ---

async fn audio_distributor_task(manager: Arc<CallManager>) -> Result<(), Box<dyn std::error::Error>> {
    info!("Audio distributor task started.");
    let mut input_consumer = manager.global_audio_input_rx.lock().await;
    let mut input_frame_buffer = vec![0.0f32; SAMPLES_PER_FRAME * CHANNELS as usize];

    loop {
        if input_consumer.len() >= input_frame_buffer.len() {
            input_consumer.pop_slice(&mut input_frame_buffer);

            let i16_samples: Vec<i16> = input_frame_buffer
                .iter()
                .map(|&s| (s * i16::MAX as f32) as i16)
                .collect();

            let calls_guard = manager.calls.lock().await;
            for call in calls_guard.values() {
                if let Err(e) = call.audio_input_rx.send(i16_samples.clone()).await {
                    error!("Failed to send audio to call {}: {:?}", call.call_id, e);
                }
            }
        } else {
            tokio::time::sleep(tokio::time::Duration::from_millis(FRAME_SIZE_MS / 2)).await;
        }
    }
}

async fn audio_mixer_task(manager: Arc<CallManager>) -> Result<(), Box<dyn std::error::Error>> {
    info!("Audio mixer task started.");
    let mut output_producer = manager.global_audio_output_tx.lock().await;
    let mixer_input_rx = manager.mixer_input_rx.clone();

    loop {
        let mut mixed_frame = vec![0i16; SAMPLES_PER_FRAME * CHANNELS as usize];
        let mut active_sources = 0;

        while let Ok(frame) = mixer_input_rx.try_recv() {
            active_sources += 1;
            for (i, &sample) in frame.iter().enumerate() {
                mixed_frame[i] = mixed_frame[i].saturating_add(sample);
            }
        }

        if active_sources > 0 {
            let f32_samples: Vec<f32> = mixed_frame
                .iter()
                .map(|&s| s as f32 / i16::MAX as f32)
                .collect();
            output_producer.push_slice(&f32_samples);
        } else {
            output_producer.push_slice(&vec![0.0f32; SAMPLES_PER_FRAME * CHANNELS as usize]);
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(FRAME_SIZE_MS)).await;
    }
}

// --- Per-Call RTP Media Tasks (unchanged) ---

async fn rtp_send_task(call: Arc<Call>) {
    info!("RTP send task for call {} started.", call.call_id);
    let mut audio_sequence_number = 0;
    let mut dtmf_sequence_number = 0;
    let mut encoder = call.encoder.lock().await;

    loop {
        tokio::select! {
            dtmf_event_opt = call.dtmf_tx.recv() => {
                if let Some(dtmf_event) = dtmf_event_opt {
                    info!("Sending DTMF digit {:?} for call {}", DtmfEvent::event_code_to_char(dtmf_event.digit), call.call_id);
                    let mut payload = Vec::new();
                    payload.push(dtmf_event.digit);
                    payload.push(if dtmf_event.end_of_event { 0x80 } else { 0x00 });
                    payload.extend_from_slice(&dtmf_event.duration_ms.to_be_bytes());

                    let header = RtpHeader {
                        version: 2,
                        padding: false,
                        extension: false,
                        csrc_count: 0,
                        marker: dtmf_event.end_of_event,
                        payload_type: DTMF_PAYLOAD_TYPE,
                        sequence_number: dtmf_sequence_number,
                        timestamp: dtmf_sequence_number * (DTMF_CLOCK_RATE / 50),
                        ssrc: 0xDEADBEEF,
                        csrc: vec![],
                    };
                    let packet = RtpPacket::new(header, payload);
                    let mut buf = Vec::new();
                    packet.write_to(&mut buf).expect("Failed to write DTMF RTP packet");

                    if let Err(e) = call.rtp_socket.send_to(&buf, call.remote_rtp_addr).await {
                        error!("Failed to send DTMF RTP packet for call {}: {:?}", call.call_id, e);
                    }
                    dtmf_sequence_number += 1;
                } else {
                    break;
                }
            },
            audio_samples_opt = call.audio_input_rx.recv() => {
                if let Some(i16_samples) = audio_samples_opt {
                    let mut encoded_packet = vec![0; 1000];
                    match encoder.encode(&i16_samples, &mut encoded_packet) {
                        Ok(bytes_encoded) => {
                            let header = RtpHeader {
                                version: 2,
                                padding: false,
                                extension: false,
                                csrc_count: 0,
                                marker: false,
                                payload_type: 96,
                                sequence_number: audio_sequence_number,
                                timestamp: audio_sequence_number * SAMPLES_PER_FRAME as u32,
                                ssrc: 0xDEADBEEF,
                                csrc: vec![],
                            };
                            let packet = RtpPacket::new(header, encoded_packet[..bytes_encoded].to_vec());
                            let mut buf = Vec::new();
                            packet.write_to(&mut buf).expect("Failed to write RTP packet");

                            if let Err(e) = call.rtp_socket.send_to(&buf, call.remote_rtp_addr).await {
                                error!("Failed to send audio RTP packet for call {}: {:?}", call.call_id, e);
                            }
                            audio_sequence_number += 1;
                        },
                        Err(e) => error!("Opus encode error for call {}: {:?}", call.call_id, e),
                    }
                } else {
                    break;
                }
            }
        }
    }
    info!("RTP send task for call {} finished.", call.call_id);
}

async fn rtp_recv_task(call: Arc<Call>) {
    info!("RTP receive task for call {} started.", call.call_id);
    let mut buf = vec![0u8; 2048];
    let mut decoder = call.decoder.lock().await;

    loop {
        match call.rtp_socket.recv_from(&mut buf).await {
            Ok((len, src_addr)) => {
                if src_addr != call.remote_rtp_addr {
                    debug!("Ignoring RTP packet from unexpected source {} for call {}", src_addr, call.call_id);
                    continue;
                }
                if let Ok(rtp_packet) = RtpPacket::parse(&buf[..len]) {
                    if rtp_packet.header.payload_type == DTMF_PAYLOAD_TYPE {
                        if rtp_packet.payload.len() >= 4 {
                            let event_code = rtp_packet.payload[0];
                            let end_bit = (rtp_packet.payload[1] & 0x80) != 0;
                            let duration_bytes: [u8; 2] = [rtp_packet.payload[2], rtp_packet.payload[3]];
                            let duration_ms = u16::from_be_bytes(duration_bytes);

                            if let Some(digit_char) = DtmfEvent::event_code_to_char(event_code) {
                                info!(
                                    "Received DTMF digit '{}' (code {}) for call {} with duration {}ms, end_of_event: {}",
                                    digit_char, event_code, call.call_id, duration_ms, end_bit
                                );
                            } else {
                                warn!("Received unknown DTMF event code {} for call {}", event_code, call.call_id);
                            }
                        } else {
                            warn!("Received malformed DTMF RTP packet for call {}", call.call_id);
                        }
                    } else if rtp_packet.header.payload_type == 96 { // Opus audio
                        let mut pcm_output = vec![0i16; SAMPLES_PER_FRAME * CHANNELS as usize];
                        match decoder.decode(&rtp_packet.payload, &mut pcm_output, false) {
                            Ok(samples_decoded) => {
                                debug!("Decoded {} samples of Opus audio for call {}.", samples_decoded, call.call_id);
                                if let Err(e) = call.audio_output_tx.send(pcm_output[..samples_decoded * CHANNELS as usize].to_vec()).await {
                                    error!("Failed to send decoded audio to mixer for call {}: {:?}", call.call_id, e);
                                }
                            },
                            Err(e) => error!("Opus decode error for call {}: {:?}", call.call_id, e),
                        }
                    } else {
                        debug!("Received unknown RTP payload type {} for call {}", rtp_packet.header.payload_type, call.call_id);
                    }
                } else {
                    error!("Failed to parse RTP packet from {} for call {}", src_addr, call.call_id);
                }
            },
            Err(e) => {
                error!("RTP receive error for call {}: {:?}", e, call.call_id);
                break;
            }
        }
    }
    info!("RTP receive task for call {} finished.", call.call_id);
}

// --- VoIP Integration Functions ---

pub async fn start_sip_client() -> Result<(), Box<dyn std::error::Error>> {
    info!("Starting VoIP integration...");

    let input_rb = HeapRb::<f32>::new(SAMPLES_PER_FRAME * 10);
    let (input_producer, input_consumer) = input_rb.split();

    let output_rb = HeapRb::<f32>::new(SAMPLES_PER_FRAME * 10);
    let (output_producer, output_consumer) = output_rb.split();

    let _audio_streams = init_audio_streams(input_producer, output_consumer).await?;

    let call_manager = CallManager::new(input_consumer, output_producer);
    let call_manager_arc = call_manager.clone();

    tokio::spawn(audio_distributor_task(call_manager_arc.clone()));
    tokio::spawn(audio_mixer_task(call_manager_arc.clone()));

    let local_sip_addr: SocketAddr = LOCAL_SIP_ADDR.parse()?;
    let (transport_tx, mut transport_rx) = mpsc::channel(32);
    let transport = rsip_transport::Transport::new(
        TransportType::Udp,
        local_sip_addr,
        transport_tx,
    );
    let transport_arc = Arc::new(transport);
    transport_arc.start().await?;

    let transport_clone = transport_arc.clone();
    tokio::spawn(async move {
        while let Some(event) = transport_rx.recv().await {
            handle_transport_event(&transport_clone, event, call_manager_arc.clone()).await;
        }
    });

    // SIP Registration
    let from_uri: Uri = format!("sip:vui_user@{}", local_sip_addr.ip()).parse()?;
    let to_uri: Uri = format!("sip:vui_user@{}", local_sip_addr.ip()).parse()?;
    let contact_uri: Uri = format!("sip:vui_user@{}:{}", local_sip_addr.ip(), local_sip_addr.port()).parse()?;
    let register_uri: Uri = format!("sip:{}", SIP_SERVER_ADDR.split(':').next().unwrap_or("127.0.0.1")).parse()?;

    info!("Attempting to register with SIP server: {}", SIP_SERVER_ADDR);
    send_register(&transport_arc, from_uri.clone(), to_uri.clone(), contact_uri.clone(), register_uri.clone()).await?;

    // Simulate making a call after a delay
    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    let target_uri: Uri = "sip:another_user@127.0.0.1".parse()?;
    make_call(&transport_arc, from_uri.clone(), target_uri, call_manager.clone()).await?;

    // Simulate sending DTMF '1' after 10 seconds
    tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
    // Note: You'll need to get the actual call_id from a successful call setup
    // For demonstration, we'll use a placeholder. In a real app, you'd store
    // the call_id returned by make_call or answer_call.
    let simulated_call_id = "simulated_call_id".to_string(); // Replace with actual call_id
    if let Some(call) = call_manager.calls.lock().await.get(&simulated_call_id) {
        info!("Simulating sending DTMF '1' for call {}", call.call_id);
        send_dtmf(call.clone(), '1', 160).await?; // 160ms duration (2 RTP packets at 8kHz clock)
    } else {
        warn!("Could not find simulated call to send DTMF. Call ID: {}", simulated_call_id);
    }


    info!("VoIP integration started successfully.");
    tokio::signal::ctrl_c().await?;
    info!("Ctrl-C received, shutting down.");
    Ok(())
}

async fn handle_transport_event(transport: &Arc<Transport>, event: TransportEvent, manager: Arc<CallManager>) {
    match event {
        TransportEvent::Request(request) => {
            info!("Received SIP Request: {:?}", request.method());
            match request.method() {
                Method::Invite => {
                    info!("Incoming INVITE from: {:?}", request.from_header().map(|f| f.uri()));
                    if let Some(body) = request.body() {
                        if let Ok(sdp_body) = std::str::from_utf8(body) {
                            match SdpSession::parse(sdp_body) {
                                Ok(remote_sdp) => {
                                    info!("Parsed incoming SDP: {:?}", remote_sdp);
                                    if let Err(e) = answer_call(transport, request, remote_sdp, manager).await {
                                        error!("Failed to answer call: {:?}", e);
                                    }
                                },
                                Err(e) => error!("Failed to parse incoming SDP: {:?}", e),
                            }
                        } else {
                            error!("INVITE received with non-UTF8 SDP body.");
                            if let Err(e) = send_response(transport, &request, StatusCode::BadRequest, Some("Bad Request - Invalid SDP".to_string())).await {
                                error!("Failed to send error response: {:?}", e);
                            }
                        }
                    } else {
                        error!("INVITE received without SDP body.");
                        if let Err(e) = send_response(transport, &request, StatusCode::BadRequest, Some("Bad Request - Missing SDP".to_string())).await {
                            error!("Failed to send error response: {:?}", e);
                        }
                    }
                },
                Method::Bye => {
                    info!("Call ended by: {:?}", request.from_header().map(|f| f.uri()));
                    if let Some(call_id) = request.call_id_header().map(|c| c.value().to_string()) {
                        manager.remove_call(&call_id).await;
                    }
                    if let Err(e) = send_response(transport, &request, StatusCode::Ok, None).await {
                        error!("Failed to send OK for BYE: {:?}", e);
                    }
                },
                Method::Ack => {
                    info!("Received ACK for outgoing call.");
                    // No response needed for ACK
                },
                Method::Register => {
                    info!("Received REGISTER request (should be response). Ignoring.");
                    // This client only sends REGISTER, not receives it.
                },
                _ => debug!("Unhandled SIP Request method: {:?}", request.method()),
            }
        },
        TransportEvent::Response(response) => {
            info!("Received SIP Response: {:?}", response.status_code());
            match response.status_code() {
                StatusCode::Ok => {
                    if response.cseq_header().map(|c| c.method()) == Some(&Method::Register) {
                        info!("SIP Registration successful!");
                    } else if response.cseq_header().map(|c| c.method()) == Some(&Method::Invite) {
                        info!("Received 200 OK for INVITE.");
                        // This is handled in make_call, which awaits the response.
                    }
                },
                _ => {
                    error!("SIP Response failed with status: {:?}", response.status_code());
                }
            }
        },
        TransportEvent::Error(e) => {
            error!("SIP Transport Error: {:?}", e);
        },
        _ => debug!("Unhandled Transport event: {:?}", event),
    }
}

async fn send_register(
    transport: &Arc<Transport>,
    from_uri: Uri,
    to_uri: Uri,
    contact_uri: Uri,
    register_uri: Uri,
) -> Result<(), Box<dyn std::error::Error>> {
    let local_sip_addr: SocketAddr = LOCAL_SIP_ADDR.parse()?;
    let call_id = CallId::from_str(&Uuid::new_v4().to_string())?;
    let cseq = Cseq::new(1, Method::Register);
    let via = Via::new(
        Version::new(2, 0),
        TransportType::Udp,
        local_sip_addr.ip().to_string(),
        Some(local_sip_addr.port()),
    );
    let max_forwards = MaxForwards::new(70);
    let user_agent = UserAgent::from_str("VUI-Client/0.1")?;
    let expires = Expires::new(3600); // Register for 1 hour

    let request = Request::new(
        Method::Register,
        register_uri.clone(),
        vec![
            Box::new(via),
            Box::new(From::new(from_uri)),
            Box::new(To::new(to_uri)),
            Box::new(call_id),
            Box::new(cseq),
            Box::new(max_forwards),
            Box::new(Contact::new(contact_uri)),
            Box::new(expires),
            Box::new(user_agent),
        ],
        None,
    );

    transport.send_request(request, SIP_SERVER_ADDR.parse()?).await?;
    Ok(())
}

async fn send_response(
    transport: &Arc<Transport>,
    request: &Request,
    status_code: StatusCode,
    body: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut response = Response::new(
        Version::new(2, 0),
        status_code,
        request.cseq_header().cloned().ok_or("Missing CSeq header")?,
        request.call_id_header().cloned().ok_or("Missing Call-ID header")?,
        request.from_header().cloned().ok_or("Missing From header")?,
        request.to_header().cloned().ok_or("Missing To header")?,
        request.via_header().cloned().ok_or("Missing Via header")?,
    );

    if let Some(b) = body {
        response.set_body(b.into_bytes());
        response.add_header(ContentType::from_str("application/sdp")?);
        response.add_header(ContentLength::new(response.body().len() as u32));
    } else {
        response.add_header(ContentLength::new(0));
    }

    transport.send_response(response, request.source().unwrap()).await?;
    Ok(())
}

pub async fn make_call(transport: &Arc<Transport>, from_uri: Uri, target_uri: Uri, manager: Arc<CallManager>) -> Result<(), Box<dyn std::error::Error>> {
    info!("Attempting to make a call to: {}", target_uri);

    let local_rtp_port = manager.get_next_rtp_port().await;
    let local_ip = LOCAL_SIP_ADDR.split(':').next().unwrap_or("127.0.0.1");
    let local_sip_addr: SocketAddr = LOCAL_SIP_ADDR.parse()?;

    // Generate SDP offer
    let mut sdp_offer = SdpSession::default();
    sdp_offer.version = 0;
    sdp_offer.origin = format!("- 12345 12345 IN IP4 {}", local_ip);
    sdp_offer.session_name = "VUI Call".to_string();
    sdp_offer.connection_info = format!("IN IP4 {}", local_ip);
    sdp_offer.time_description = "0 0".to_string();

    let mut audio_media = SdpMediaDescription::default();
    audio_media.media_type = "audio".to_string();
    audio_media.port = local_rtp_port;
    audio_media.protocol = "RTP/AVP".to_string();
    audio_media.formats = vec![96, 0, 8, DTMF_PAYLOAD_TYPE];
    audio_media.attributes.insert("rtpmap".to_string(), "96 Opus/48000/2".to_string());
    audio_media.attributes.insert("fmtp".to_string(), "96 minptime=10;useinbandfec=1".to_string());
    audio_media.attributes.insert("rtpmap".to_string(), format!("{} telephone-event/{}", DTMF_PAYLOAD_TYPE, DTMF_CLOCK_RATE));
    audio_media.attributes.insert("sendrecv".to_string(), "".to_string());

    sdp_offer.media_descriptions.push(audio_media);

    let sdp_string = sdp_offer.generate();
    info!("Generated SDP Offer:\n{}", sdp_string);

    let call_id = CallId::from_str(&Uuid::new_v4().to_string())?;
    let cseq = Cseq::new(1, Method::Invite);
    let via = Via::new(
        Version::new(2, 0),
        TransportType::Udp,
        local_sip_addr.ip().to_string(),
        Some(local_sip_addr.port()),
    );
    let max_forwards = MaxForwards::new(70);
    let contact_uri: Uri = format!("sip:vui_user@{}:{}", local_sip_addr.ip(), local_sip_addr.port()).parse()?;
    let allow = Allow::from_str("INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER, SUBSCRIBE, NOTIFY, REFER, MESSAGE, INFO, PRACK, UPDATE")?;
    let supported = Supported::from_str("replaces, timer")?;

    let request = Request::new(
        Method::Invite,
        target_uri.clone(),
        vec![
            Box::new(via),
            Box::new(From::new(from_uri)),
            Box::new(To::new(target_uri.clone())),
            Box::new(call_id.clone()),
            Box::new(cseq),
            Box::new(max_forwards),
            Box::new(Contact::new(contact_uri)),
            Box::new(ContentType::from_str("application/sdp")?),
            Box::new(ContentLength::new(sdp_string.len() as u32)),
            Box::new(allow),
            Box::new(supported),
        ],
        Some(sdp_string.into_bytes()),
    );

    let response = transport.send_request(request, SIP_SERVER_ADDR.parse()?).await?;

    if response.status_code() == &StatusCode::Ok {
        if let Some(body) = response.body() {
            if let Ok(sdp_body) = std::str::from_utf8(body) {
                let remote_sdp = SdpSession::parse(sdp_body)?;
                info!("Received 200 OK with SDP: {:?}", remote_sdp);

                let remote_rtp_addr_str = remote_sdp.connection_info.split_whitespace().last().unwrap_or("127.0.0.1");
                let remote_rtp_port = remote_sdp.media_descriptions.first().map(|m| m.port).unwrap_or(0);
                let remote_rtp_addr: SocketAddr = format!("{}:{}", remote_rtp_addr_str, remote_rtp_port).parse()?;

                create_and_start_call(
                    call_id.value().to_string(),
                    target_uri,
                    local_rtp_port,
                    remote_rtp_addr,
                    manager,
                ).await?;

                // Send ACK
                let ack_cseq = Cseq::new(cseq.value(), Method::Ack);
                let ack_request = Request::new(
                    Method::Ack,
                    response.uri().cloned().ok_or("Missing URI in 200 OK")?,
                    vec![
                        Box::new(response.via_header().cloned().ok_or("Missing Via header in 200 OK")?),
                        Box::new(response.from_header().cloned().ok_or("Missing From header in 200 OK")?),
                        Box::new(response.to_header().cloned().ok_or("Missing To header in 200 OK")?),
                        Box::new(response.call_id_header().cloned().ok_or("Missing Call-ID header in 200 OK")?),
                        Box::new(ack_cseq),
                        Box::new(MaxForwards::new(70)),
                        Box::new(ContentLength::new(0)),
                    ],
                    None,
                );
                transport.send_request(ack_request, SIP_SERVER_ADDR.parse()?).await?;
                info!("ACK sent for outgoing call.");

            } else {
                error!("200 OK for INVITE without valid SDP body.");
            }
        } else {
            error!("200 OK for INVITE without SDP body.");
        }
    } else {
        error!("Outgoing INVITE failed with status: {:?}", response.status_code());
    }

    Ok(())
}

pub async fn answer_call(transport: &Arc<Transport>, incoming_invite: Request, remote_sdp: SdpSession, manager: Arc<CallManager>) -> Result<(), Box<dyn std::error::Error>> {
    info!("Answering incoming call...");

    let local_rtp_port = manager.get_next_rtp_port().await;
    let local_ip = LOCAL_SIP_ADDR.split(':').next().unwrap_or("127.0.0.1");

    let mut local_audio_media: Option<SdpMediaDescription> = None;
    let local_supported_formats = vec![96, 0, 8, DTMF_PAYLOAD_TYPE];

    for remote_media in &remote_sdp.media_descriptions {
        if remote_media.media_type == "audio" {
            let mut common_formats: Vec<u8> = Vec::new();
            for &remote_format in &remote_media.formats {
                if local_supported_formats.contains(&remote_format) {
                    common_formats.push(remote_format);
                }
            }

            if !common_formats.is_empty() {
                let mut media = SdpMediaDescription::default();
                media.media_type = "audio".to_string();
                media.port = local_rtp_port;
                media.protocol = "RTP/AVP".to_string();
                media.formats = common_formats;

                if let Some(rtpmap) = remote_media.attributes.get("rtpmap") {
                    media.attributes.insert("rtpmap".to_string(), rtpmap.clone());
                }
                if let Some(fmtp) = remote_media.attributes.get("fmtp") {
                    media.attributes.insert("fmtp".to_string(), fmtp.clone());
                }
                if media.formats.contains(&DTMF_PAYLOAD_TYPE) {
                    media.attributes.insert("rtpmap".to_string(), format!("{} telephone-event/{}", DTMF_PAYLOAD_TYPE, DTMF_CLOCK_RATE));
                }
                media.attributes.insert("sendrecv".to_string(), "".to_string());

                local_audio_media = Some(media);
                break;
            }
        }
    }

    let sdp_answer_session = if let Some(audio_media) = local_audio_media {
        let mut sdp_answer = SdpSession::default();
        sdp_answer.version = 0;
        sdp_answer.origin = format!("- 12345 12345 IN IP4 {}", local_ip);
        sdp_answer.session_name = "VUI Call".to_string();
        sdp_answer.connection_info = format!("IN IP4 {}", local_ip);
        sdp_answer.time_description = "0 0".to_string();
        sdp_answer.media_descriptions.push(audio_media);
        sdp_answer
    } else {
        error!("No common audio codecs found or no audio stream in remote SDP.");
        return send_response(transport, &incoming_invite, StatusCode::NotAcceptableHere, Some("No common codecs".to_string())).await.map_err(Into::into);
    };

    let sdp_string = sdp_answer_session.generate();
    info!("Generated SDP Answer:\n{}", sdp_string);

    let call_id = incoming_invite.call_id_header().cloned().ok_or("Missing Call-ID header")?.value().to_string();
    let remote_uri = incoming_invite.from_header().cloned().ok_or("Missing From header")?.uri().cloned()?;

    let remote_rtp_addr_str = remote_sdp.connection_info.split_whitespace().last().unwrap_or("127.0.0.1");
    let remote_rtp_port = remote_sdp.media_descriptions.first().map(|m| m.port).unwrap_or(0);
    let remote_rtp_addr: SocketAddr = format!("{}:{}", remote_rtp_addr_str, remote_rtp_port).parse()?;

    create_and_start_call(
        call_id.clone(),
        remote_uri,
        local_rtp_port,
        remote_rtp_addr,
        manager,
    ).await?;

    send_response(transport, &incoming_invite, StatusCode::Ok, Some(sdp_string)).await?;
    info!("200 OK sent for INVITE.");
    Ok(())
}

async fn create_and_start_call(
    call_id: String,
    remote_uri: Uri,
    local_rtp_port: u16,
    remote_rtp_addr: SocketAddr,
    manager: Arc<CallManager>,
) -> Result<(), Box<dyn std::error::Error>> {
    info!("Creating new call: {}", call_id);

    let local_rtp_addr_str = format!("{}:{}", LOCAL_SIP_ADDR.split(':').next().unwrap_or("127.0.0.1"), local_rtp_port);
    let rtp_socket = Arc::new(UdpSocket::bind(local_rtp_addr_str.parse::<SocketAddr>()?).await?);

    let encoder = Arc::new(Mutex::new(Encoder::new(SAMPLE_RATE, Channels::Mono, Application::Voip)?));
    encoder.lock().await.set_bitrate(opus::Bitrate::Auto)?;

    let decoder = Arc::new(Mutex::new(Decoder::new(SAMPLE_RATE, Channels::Mono)?));

    let (audio_input_tx, audio_input_rx) = mpsc::channel(10);
    let (dtmf_tx, dtmf_rx) = mpsc::channel(10);
    let audio_output_tx = manager.mixer_input_tx.clone();

    // Create dummy Call instances for spawning tasks, passing the actual channels
    // The `Call` struct itself holds the `JoinHandle`s, so we need to create a temporary
    // `Call` instance for the spawned tasks to own the necessary `Arc`s and channels.
    // The main `Call` instance will then receive the `JoinHandle`s.
    let call_for_send_task = Arc::new(Call {
        call_id: call_id.clone(),
        remote_uri: remote_uri.clone(),
        local_rtp_port,
        remote_rtp_addr,
        encoder: encoder.clone(),
        decoder: Arc::new(Mutex::new(Decoder::new(SAMPLE_RATE, Channels::Mono)?)), // Dummy decoder
        rtp_socket: rtp_socket.clone(),
        audio_input_rx, // This is the actual receiver for the send task
        audio_output_tx: manager.mixer_input_tx.clone(), // Dummy for send task
        dtmf_tx: dtmf_tx.clone(), // This is the actual sender for the send task
        _rtp_send_handle: tokio::spawn(async {}), // Placeholder
        _rtp_recv_handle: tokio::spawn(async {}), // Placeholder
    });

    let call_for_recv_task = Arc::new(Call {
        call_id: call_id.clone(),
        remote_uri: remote_uri.clone(),
        local_rtp_port,
        remote_rtp_addr,
        encoder: Arc::new(Mutex::new(Encoder::new(SAMPLE_RATE, Channels::Mono, Application::Voip)?)), // Dummy encoder
        decoder: decoder.clone(), // This is the actual decoder for the recv task
        rtp_socket: rtp_socket.clone(),
        audio_input_rx: mpsc::channel(1).1, // Dummy receiver for recv task
        audio_output_tx: manager.mixer_input_tx.clone(), // This is the actual sender for the recv task
        dtmf_tx: mpsc::channel(1).0, // Dummy sender for recv task
        _rtp_send_handle: tokio::spawn(async {}), // Placeholder
        _rtp_recv_handle: tokio::spawn(async {}), // Placeholder
    });

    let rtp_send_handle = tokio::spawn(rtp_send_task(call_for_send_task));
    let rtp_recv_handle = tokio::spawn(rtp_recv_task(call_for_recv_task));

    let call_arc = Arc::new(Call {
        call_id: call_id.clone(),
        remote_uri,
        local_rtp_port,
        remote_rtp_addr,
        encoder,
        decoder,
        rtp_socket,
        audio_input_rx: mpsc::channel(1).1, // These are now dummy channels for the main Call struct
        audio_output_tx: async_channel::unbounded().0, // as the actual ones are moved into the tasks
        dtmf_tx: mpsc::channel(1).0,
        _rtp_send_handle: rtp_send_handle,
        _rtp_recv_handle: rtp_recv_handle,
    });

    manager.add_call(call_arc).await;
    info!("Call {} established on local RTP port {}.", call_id, local_rtp_port);
    Ok(())
}

pub async fn hang_up_call(transport: &Arc<Transport>, call_id: &str, manager: Arc<CallManager>) -> Result<(), Box<dyn std::error::Error>> {
    info!("Hanging up call with ID: {}", call_id);
    // In a real scenario, you'd retrieve the call details from the manager
    // and send a BYE message to the remote party.
    // For now, we just remove it from the manager.
    manager.remove_call(call_id).await;
    info!("BYE message (simulated) sent for call ID: {}", call_id);
    Ok(())
}

pub async fn send_dtmf(call: Arc<Call>, digit: char, duration_ms: u16) -> Result<(), Box<dyn std::error::Error>> {
    let event_code = DtmfEvent::char_to_event_code(digit)
        .ok_or_else(|| format!("Invalid DTMF digit: {}", digit))?;

    let packet_interval_ms = (DTMF_CLOCK_RATE / 50) as u16;
    let num_packets = (duration_ms + packet_interval_ms - 1) / packet_interval_ms;

    for i in 0..num_packets {
        let current_duration = (i + 1) * packet_interval_ms;
        let end_of_event = i == num_packets - 1;

        let dtmf_event = DtmfEvent {
            digit: event_code,
            duration_ms: current_duration,
            end_of_event,
        };
        call.dtmf_tx.send(dtmf_event).await?;
        tokio::time::sleep(tokio::time::Duration::from_millis(packet_interval_ms as u64)).await;
    }
    Ok(())
}
