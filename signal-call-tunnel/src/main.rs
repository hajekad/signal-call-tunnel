mod config;
mod control;
mod group;
mod platform;
mod pipe_audio;
mod video;

use std::io::BufRead;
use std::io::BufReader;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use anyhow::{Context, Result};
use log::{debug, error, info};

use ringrtc::common::{CallConfig, CallId, CallMediaType, DataMode, DeviceId};
use ringrtc::core::{
    call_manager::{CallManager, CreateGroupCallParams},
    endpoint::{IceConfig, LocalMedia},
    group_call, signaling,
};
use ringrtc::lite::sfu::GroupMember;
use ringrtc::lite::http;
use ringrtc::native::{NativeCallContext, NativePlatform, PeerId};
use ringrtc::virtual_audio::VirtualAudioDevicePair;
use ringrtc::webrtc::{
    media::{VideoFrame, VideoSink},
    peer_connection_factory::{
        AudioBackend, AudioConfig, IceServer, IceServers, PeerConnectionFactory,
    },
};

use crate::config::{AudioMode, Config};
use crate::control::{ControlMessage, start_control_channel};
use crate::pipe_audio::PipeAudioDevice;
use crate::video::VideoPipe;
use crate::platform::{
    PlatformEvent, TunnelGroupHandler, TunnelSignalingSender, TunnelStateHandler,
};

/// Holds the audio backend's lifecycle resources for the duration of a call.
enum AudioBinding {
    /// Per-call virtual audio devices owned by the tunnel.
    Device(VirtualAudioDevicePair),
    /// Pipe mode keeps no host resources; the socket is owned by the ADM thread.
    Pipe,
}

/// Dummy video sink that discards all frames.
#[derive(Debug)]
struct NullVideoSink;

impl VideoSink for NullVideoSink {
    fn on_video_frame(&self, _track_id: u32, _frame: VideoFrame) {}
    fn box_clone(&self) -> Box<dyn VideoSink> {
        Box::new(NullVideoSink)
    }
}

/// The HTTP client RingRTC answers through (set once the CallManager exists).
static HTTP: OnceLock<http::DelegatingClient> = OnceLock::new();

/// HTTPS for the group call's SFU, with normal certificate checks (webpki roots).
#[derive(Clone)]
struct SfuHttpClient;

impl http::Delegate for SfuHttpClient {
    fn send_request(&self, request_id: u32, request: http::Request) {
        std::thread::spawn(move || {
            let response = sfu_request(request);
            if let Some(client) = HTTP.get() {
                client.received_response(request_id, response);
            }
        });
    }
}

fn sfu_request(request: http::Request) -> Option<http::Response> {
    if !request.url.starts_with("https://") {
        error!("Refusing a non-HTTPS SFU request");
        return None;
    }
    // Signal's SFU has a certificate from Signal's own CA: trust that root only, as the
    // Signal apps do (the same root libsignal pins)
    static SIGNAL_ROOT: &[u8] = include_bytes!("signal-root.der");
    let roots = ureq::tls::RootCerts::Specific(std::sync::Arc::new(vec![
        ureq::tls::Certificate::from_der(SIGNAL_ROOT),
    ]));
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .tls_config(ureq::tls::TlsConfig::builder().root_certs(roots).build())
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .into();
    let mut builder = match request.method {
        http::Method::Get => agent.get(&request.url).force_send_body(),
        http::Method::Delete => agent.delete(&request.url).force_send_body(),
        http::Method::Put => agent.put(&request.url),
        http::Method::Post => agent.post(&request.url),
    };
    for (key, value) in &request.headers {
        builder = builder.header(key, value);
    }
    let result = match request.body {
        Some(body) => builder.send(&body[..]),
        None => builder.send_empty(),
    };
    match result {
        Ok(mut response) => {
            let code = response.status().as_u16();
            let body = response
                .body_mut()
                .with_config()
                .limit(4 * 1024 * 1024)
                .read_to_vec()
                .unwrap_or_default();
            Some(http::Response {
                status: code.into(),
                body,
            })
        }
        Err(e) => {
            error!("SFU request failed: {}", e);
            None
        }
    }
}

fn group_members(members: Vec<control::GroupMemberConfig>) -> Vec<GroupMember> {
    members
        .into_iter()
        .map(|m| GroupMember {
            user_id: m.user_id,
            member_id: m.member_id,
        })
        .collect()
}

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format_timestamp_millis()
        .init();

    // Read config from the first line of stdin, keep stdin open for control messages
    let stdin = std::io::stdin();
    let mut stdin_reader = BufReader::new(stdin);
    let mut config_line = String::new();
    stdin_reader
        .read_line(&mut config_line)
        .context("failed to read config from stdin")?;
    let config: Config =
        serde_json::from_str(&config_line).context("failed to parse config JSON")?;

    info!(
        "signal-call-tunnel starting: call_id={}, is_outgoing={}",
        config.call_id, config.is_outgoing
    );

    // Set up the audio backend.  Either real host audio via per-call virtual
    // devices (default) or a Unix-socket PCM pipe (selected via config or the
    // SIGNAL_CALL_TUNNEL_AUDIO_MODE env var).  In both cases the names we report
    // over the control channel tell the parent how to reach the audio:
    // a device name for the virtual backend, or `unix:<path>` for the pipe.
    let (audio_config, audio_binding, input_report, output_report) =
        match config.resolve_audio_mode() {
            AudioMode::Pipe => {
                let socket_path = config.pipe_socket_path();
                info!("Audio mode: pipe (socket {})", socket_path.display());
                let report = format!("unix:{}", socket_path.display());
                // Bind the socket now so failures surface before the call starts
                // and so it exists by the time we report its path to the parent.
                let device = PipeAudioDevice::new(socket_path)
                    .context("failed to create pipe audio device")?;
                let audio_config = AudioConfig {
                    audio_backend: AudioBackend::Custom(Arc::new(device)),
                    ..Default::default()
                };
                (
                    audio_config,
                    AudioBinding::Pipe,
                    report.clone(),
                    report,
                )
            }
            AudioMode::Device => {
                // Create virtual audio devices (signal-call-tunnel owns their
                // lifecycle). On macOS, BlackHole drivers must be pre-installed
                // with matching names (requires root), so we default to fixed
                // names. On Linux, PulseAudio virtual sinks are created
                // dynamically, so per-call unique names avoid collisions.
                let input_name = config.input_device_name.clone().unwrap_or_else(|| {
                    if cfg!(target_os = "macos") {
                        "signal_input".to_string()
                    } else {
                        format!("signal_input_{}", config.call_id)
                    }
                });
                let output_name = config.output_device_name.clone().unwrap_or_else(|| {
                    if cfg!(target_os = "macos") {
                        "signal_output".to_string()
                    } else {
                        format!("signal_output_{}", config.call_id)
                    }
                });

                let virtual_audio = VirtualAudioDevicePair::new(&input_name, &output_name)?;
                info!(
                    "Virtual audio devices: input={}, output={}",
                    virtual_audio.input_source(),
                    virtual_audio.output_sink()
                );
                let input_report = virtual_audio.input_source().to_string();
                let output_report = virtual_audio.output_sink().to_string();
                (
                    AudioConfig::default(),
                    AudioBinding::Device(virtual_audio),
                    input_report,
                    output_report,
                )
            }
        };

    // Pipe mode also carries video, on a socket next to the audio one
    let (video_commands, video_command_rx) = mpsc::channel::<video::Command>();
    let video_pipe = match &audio_binding {
        AudioBinding::Pipe => {
            let mut path = config.pipe_socket_path().into_os_string();
            path.push(".video");
            match VideoPipe::new(path.into(), video_commands) {
                Ok(p) => Some(p),
                Err(e) => {
                    error!("Video pipe unavailable: {}", e);
                    None
                }
            }
        }
        AudioBinding::Device(_) => None,
    };
    let mut outgoing_video: Option<ringrtc::webrtc::media::VideoTrack> = None;

    // Channel for platform events (signaling + state changes)
    let (event_sender, event_receiver) = mpsc::channel::<PlatformEvent>();

    // Start control channel (stdin for commands, stdout for events)
    let control = start_control_channel(stdin_reader, &input_report, &output_report)?;

    // Show WebRTC logs while debugging
    #[cfg(debug_assertions)]
    ringrtc::webrtc::logging::set_logger(log::LevelFilter::Debug);

    #[cfg(not(debug_assertions))]
    ringrtc::webrtc::logging::set_logger(log::LevelFilter::Warn);

    // Disable macOS VPIO (VoiceProcessingIO) for cubeb audio streams.
    // VPIO creates an aggregate device that hangs with BlackHole virtual audio
    // drivers.  Voice processing (AEC/AGC/NS) is unnecessary for virtual audio.
    // Safety: called before any threads are spawned, single-threaded at this point.
    unsafe { std::env::set_var("RINGRTC_NO_VOICE_PROCESSING", "1") };

    let mut pcf = PeerConnectionFactory::new(&audio_config, false, "", None)?;

    // The pipe backend exposes a single synthetic device and needs no
    // enumeration or selection; only the virtual-device backend does.
    if let AudioBinding::Device(virtual_audio) = &audio_binding {
        // Wait for cubeb to enumerate the virtual devices
        loop {
            std::thread::sleep(Duration::from_millis(100));
            if pcf
                .get_audio_playout_devices()
                .is_ok_and(|d| !d.list.is_empty())
                && pcf
                    .get_audio_recording_devices()
                    .is_ok_and(|d| !d.list.is_empty())
            {
                break;
            }
        }

        // Select virtual devices by name.
        //
        // We can't use set_audio_*_device_by_id() because the ADM matches on the
        // cubeb unique_id (e.g. "signal_input2ch_UID"), not the friendly name we
        // know ("signal_input").  Instead, enumerate and find the index by name.
        let input_name = virtual_audio.input_source();
        let recording_devices = pcf.get_audio_recording_devices()?;
        let recording = recording_devices
            .list
            .iter()
            .find(|d| d.name == input_name)
            .ok_or_else(|| anyhow::anyhow!("recording device '{}' not found", input_name))?
            .unique_id
            .clone();
        pcf.set_audio_recording_device_by_id(&recording, 0)?;
        info!("Selected recording device: name={}", input_name);

        let output_name = virtual_audio.output_sink();
        let playout_devices = pcf.get_audio_playout_devices()?;
        let playout = playout_devices
            .list
            .iter()
            .find(|d| d.name == output_name)
            .ok_or_else(|| anyhow::anyhow!("playout device '{}' not found", output_name))?
            .unique_id
            .clone();
        pcf.set_audio_playout_device_by_id(&playout, 0)?;
        info!("Selected playout device: name={}", output_name);
    }

    // Create platform with our trait implementations
    let signaling_sender = Box::new(TunnelSignalingSender {
        event_sender: event_sender.clone(),
    });
    let state_handler = Box::new(TunnelStateHandler {
        event_sender: event_sender.clone(),
    });
    let group_handler = Box::new(TunnelGroupHandler {
        event_sender: event_sender.clone(),
    });

    let platform = NativePlatform::new(
        signaling_sender,
        true, // should_assume_messages_sent
        state_handler,
        group_handler,
    );

    let http_client = http::DelegatingClient::new(SfuHttpClient);
    let _ = HTTP.set(http_client.clone());
    let mut call_manager = CallManager::new(platform, http_client, pcf.clone(), None)?;
    // A group call's client, once joined
    let mut group_client: Option<group_call::ClientId> = None;

    // Peer ID is set by the first createOutgoingCall or receivedOffer message.
    let mut active_peer_id = PeerId::from("remote");
    let call_id = CallId::from(config.call_id);
    let local_device_id = config.local_device_id as DeviceId;

    info!("CallManager initialized, entering event loop");

    // Register SIGTERM handler. The flag is checked every 100 ms in the event
    // loop so the process exits cleanly and Drop runs on virtual_audio.
    let terminate = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&terminate))?;

    // Spawn a thread to forward platform events to control channel
    let control_writer = control.writer.clone();
    std::thread::spawn(move || {
        for event in event_receiver {
            control_writer.send_event(&event);
        }
    });

    // Main event loop: process control messages
    loop {
        if terminate.load(Ordering::Relaxed) {
            info!("Received SIGTERM, exiting cleanly");
            // Leave a group call properly, or the SFU keeps showing us in it
            if let Some(client_id) = group_client {
                call_manager.leave(client_id);
                std::thread::sleep(Duration::from_millis(300));
                call_manager.disconnect(client_id);
                std::thread::sleep(Duration::from_millis(200));
            }
            break;
        }
        // The SFU, not a client-side timer, says when nobody else remains. Leave even if the
        // bot restarted or never saw a participant update on its video socket.
        if group::alone() {
            info!("Nobody else remains in the group call, leaving");
            if let Some(client_id) = group_client {
                call_manager.leave(client_id);
                std::thread::sleep(Duration::from_millis(300));
                call_manager.disconnect(client_id);
                std::thread::sleep(Duration::from_millis(200));
            }
            break;
        }
        while let Ok(video::Command::Camera(on)) = video_command_rx.try_recv() {
            info!("Local camera: {}", on);
            if let Some(pipe) = &video_pipe {
                pipe.set_camera(on);
            }
            if let Some(track) = &outgoing_video {
                track.set_enabled(on);
            }
            if let Some(client_id) = group_client {
                call_manager.set_outgoing_video_muted(client_id, !on);
            } else if let Ok(mut connection) = call_manager.active_connection() {
                if let Err(e) = connection.update_sender_status(signaling::SenderStatus {
                    video_enabled: Some(on),
                    ..Default::default()
                }) {
                    error!("Failed to update the camera state: {}", e);
                }
            }
        }
        // In a group call, ask the SFU for the camera the pipe shows
        if let (Some(client_id), Some(wanted)) = (group_client, group::take_video_wanted()) {
            let requests = wanted
                .into_iter()
                .map(|demux_id| group_call::VideoRequest {
                    demux_id,
                    width: 640,
                    height: 480,
                    framerate: Some(15),
                })
                .collect();
            call_manager.request_video(client_id, requests, 480);
        }
        let msg = match control.msg_receiver.recv_timeout(Duration::from_millis(100)) {
            Ok(msg) => msg,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                info!("Control channel disconnected, exiting");
                break;
            }
        };

        match msg {
            ControlMessage::CreateOutgoingCall {
                call_id: cid,
                peer_id: pid,
            } => {
                let call_id = CallId::from(cid);
                let peer_id = PeerId::from(pid.as_str());
                active_peer_id = peer_id.clone();
                info!("Creating outgoing call: call_id={}, peer_id={}", cid, pid);
                call_manager.create_outgoing_call(
                    peer_id,
                    call_id,
                    CallMediaType::Audio,
                    local_device_id,
                );
            }
            ControlMessage::Proceed {
                call_id: cid,
                ice_servers,
                hide_ip,
            } => {
                let call_id = CallId::from(cid);
                info!("Proceeding with call: call_id={}", cid);
                // Relay-only media, so neither side learns the other's IP address
                let hide_ip = hide_ip
                    || std::env::var("SIGNAL_CALL_TUNNEL_HIDE_IP").is_ok_and(|v| v == "1");

                let ice_server_list: Vec<IceServer> = ice_servers
                    .iter()
                    .map(|s| IceServer::new(
                        s.username.clone(),
                        s.password.clone(),
                        String::new(),
                        s.urls.clone(),
                    ))
                    .collect();

                let outgoing_audio_track = match pcf.create_outgoing_audio_track() {
                    Ok(t) => t,
                    Err(e) => {
                        error!("Failed to create audio track: {}", e);
                        continue;
                    }
                };
                let outgoing_video_source = match pcf.create_outgoing_video_source() {
                    Ok(s) => s,
                    Err(e) => {
                        error!("Failed to create video source: {}", e);
                        continue;
                    }
                };
                let outgoing_video_track =
                    match pcf.create_outgoing_video_track(&outgoing_video_source) {
                        Ok(t) => t,
                        Err(e) => {
                            error!("Failed to create video track: {}", e);
                            continue;
                        }
                    };

                outgoing_video_track.set_enabled(false);
                let incoming_video_sink: Box<dyn VideoSink> = match &video_pipe {
                    Some(pipe) => {
                        pipe.start_pushing(outgoing_video_source.clone());
                        pipe.sink()
                    }
                    None => Box::new(NullVideoSink),
                };
                outgoing_video = Some(outgoing_video_track.clone());
                let local_media = LocalMedia {
                    outgoing_audio_track,
                    outgoing_video_track: Some(outgoing_video_track),
                };
                let ice_config = IceConfig {
                    hide_ip,
                    ice_servers: IceServers::new(ice_server_list),
                };

                let call_config = CallConfig {
                    data_mode: if video_pipe.is_some() {
                        DataMode::Normal
                    } else {
                        DataMode::Low
                    },
                    ..Default::default()
                };

                call_manager.proceed(
                    call_id,
                    NativeCallContext,
                    call_config,
                    None,
                    local_media,
                    ice_config,
                    Some(incoming_video_sink),
                );
            }
            ControlMessage::ReceivedOffer {
                call_id: cid,
                peer_id: pid,
                sender_device_id,
                opaque,
                age_ms,
                sender_identity_key,
                receiver_identity_key,
                video,
            } => {
                let call_id = CallId::from(cid);
                let peer_id = PeerId::from(pid.as_str());
                active_peer_id = peer_id.clone();
                info!(
                    "Received offer: call_id={}, peer_id={}, sender_device={}, video={}",
                    cid, pid, sender_device_id, video
                );
                let media_type = if video {
                    CallMediaType::Video
                } else {
                    CallMediaType::Audio
                };

                let offer = match signaling::Offer::new(media_type, opaque) {
                    Ok(o) => o,
                    Err(e) => {
                        error!("Failed to parse offer: {}", e);
                        continue;
                    }
                };

                let received = signaling::ReceivedOffer {
                    offer,
                    age: Duration::from_millis(age_ms),
                    sender_device_id: sender_device_id as DeviceId,
                    receiver_device_id: local_device_id,
                    sender_identity_key,
                    receiver_identity_key,
                };

                call_manager.received_offer(peer_id, call_id, received);
            }
            ControlMessage::ReceivedAnswer {
                opaque,
                sender_device_id,
                sender_identity_key,
                receiver_identity_key,
            } => {
                info!("Received answer from device {}", sender_device_id);

                let answer = match signaling::Answer::new(opaque) {
                    Ok(a) => a,
                    Err(e) => {
                        error!("Failed to parse answer: {}", e);
                        continue;
                    }
                };

                let received = signaling::ReceivedAnswer {
                    answer,
                    sender_device_id: sender_device_id as DeviceId,
                    sender_identity_key,
                    receiver_identity_key,
                };

                call_manager.received_answer(active_peer_id.clone(), call_id, received);
            }
            ControlMessage::ReceivedIce { candidates, sender_device_id } => {
                debug!("Received {} ICE candidates", candidates.len());

                let ice_candidates: Vec<signaling::IceCandidate> = candidates
                    .into_iter()
                    .map(signaling::IceCandidate::new)
                    .collect();

                let received = signaling::ReceivedIce {
                    ice: signaling::Ice {
                        candidates: ice_candidates,
                    },
                    sender_device_id: sender_device_id as DeviceId,
                };

                call_manager.received_ice(active_peer_id.clone(), call_id, received);
            }
            ControlMessage::Accept => {
                info!("Accepting call");
                call_manager.accept_call(call_id);
            }
            ControlMessage::JoinGroup {
                group_id,
                sfu_url,
                membership_proof,
                members,
            } => {
                if group_client.is_some() {
                    continue;
                }
                info!("Joining a group call ({} members)", members.len());
                group::start();
                let tracks = (|| -> Result<_> {
                    let audio = pcf.create_outgoing_audio_track()?;
                    let source = pcf.create_outgoing_video_source()?;
                    let video = pcf.create_outgoing_video_track(&source)?;
                    Ok((audio, source, video))
                })();
                let (audio_track, video_source, video_track) = match tracks {
                    Ok(t) => t,
                    Err(e) => {
                        error!("Failed to create tracks: {}", e);
                        control.writer.send_line(
                            r#"{"type":"error","message":"failed to create tracks"}"#,
                        );
                        continue;
                    }
                };
                video_track.set_enabled(false);
                let sink: Box<dyn VideoSink> = match &video_pipe {
                    Some(pipe) => {
                        pipe.start_pushing(video_source.clone());
                        pipe.sink()
                    }
                    None => Box::new(NullVideoSink),
                };
                outgoing_video = Some(video_track.clone());
                let client_id = match call_manager.create_group_call_client(CreateGroupCallParams {
                    group_id,
                    sfu_url,
                    hkdf_extra_info: Vec::new(),
                    audio_levels_interval: Some(Duration::from_millis(500)),
                    dred_duration: 0,
                    svc_config: None,
                    outgoing_audio_track: audio_track,
                    outgoing_video_track: video_track,
                    incoming_video_sink: Some(sink),
                }) {
                    Ok(id) => id,
                    Err(e) => {
                        error!("Failed to create the group call: {}", e);
                        control.writer.send_line(
                            r#"{"type":"error","message":"failed to create the group call"}"#,
                        );
                        continue;
                    }
                };
                group_client = Some(client_id);
                call_manager.set_membership_proof(client_id, membership_proof);
                call_manager.set_group_members(client_id, group_members(members));
                call_manager.set_outgoing_audio_muted(client_id, false);
                call_manager.set_outgoing_video_muted(client_id, true);
                call_manager.set_data_mode(client_id, DataMode::Normal);
                call_manager.connect(client_id);
                group::join_requested();
                call_manager.join(client_id);
                if video_pipe.is_some() {
                    video::remote_camera(true);
                }
            }
            ControlMessage::Ring => {
                if let Some(client_id) = group_client {
                    info!("Ringing the group");
                    call_manager.group_ring(client_id, None);
                }
            }
            ControlMessage::MembershipProof { proof } => {
                if let Some(client_id) = group_client {
                    call_manager.set_membership_proof(client_id, proof);
                }
            }
            ControlMessage::GroupMembers { members } => {
                if let Some(client_id) = group_client {
                    call_manager.set_group_members(client_id, group_members(members));
                }
            }
            ControlMessage::ReceivedCallMessage {
                sender_uuid,
                sender_device_id,
                opaque,
                age_ms,
            } => {
                call_manager.received_call_message(
                    sender_uuid,
                    sender_device_id as DeviceId,
                    local_device_id,
                    opaque,
                    Duration::from_millis(age_ms),
                );
            }
            ControlMessage::Hangup if group_client.is_some() => {
                info!("Leaving the group call");
                if let Some(client_id) = group_client {
                    call_manager.leave(client_id);
                    std::thread::sleep(Duration::from_millis(500));
                    call_manager.disconnect(client_id);
                }
                std::thread::sleep(Duration::from_millis(500));
                break;
            }
            ControlMessage::Hangup => {
                info!("Hanging up");
                call_manager.hangup();
                // Give time for hangup to be sent
                std::thread::sleep(Duration::from_millis(500));
                break;
            }
        }
    }

    info!("signal-call-tunnel exiting");
    Ok(())
}
