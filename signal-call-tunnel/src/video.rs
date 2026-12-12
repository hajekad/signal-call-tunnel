//! Video over a second Unix socket next to the pipe-audio one, so a parent process can see
//! the remote camera and show its own pictures as the local camera.
//!
//! ## Stream contract
//!
//! One bidirectional `SOCK_STREAM` socket at `<audio socket>.video`, frames as
//! `kind: u8` followed by a payload; integers are little-endian.
//!
//! Tunnel to peer:
//! * `V` + `u8`: the remote camera was turned on (1) or off (0).
//! * `F` + `u32 width` + `u32 height` + `width * height * 4` RGBA bytes: a remote camera
//!   frame, upright, at most [`MAX_SIDE`] px on its long side and [`INCOMING_FPS`] per second.
//!   In a group call, frames of one participant at a time (the latest speaker).
//! * `P` + `u32 length` + UTF-8 JSON: a group call's participants changed:
//!   `{"people": [uuid, ...], "speaker": uuid or null, "camera": uuid or null}` (the
//!   latest speaker, and whose camera the frames show).
//!
//! Peer to tunnel:
//! * `E` + `u8`: turn the local camera on (1) or off (0).
//! * `F` + `u32 width` + `u32 height` + RGBA bytes (both sides even): what the local camera
//!   shows. The picture is resent at [`OUTGOING_FPS`] until it is replaced.

use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use log::{info, warn};
use ringrtc::webrtc::media::{VideoFrame, VideoPixelFormat, VideoSink, VideoSource};

/// Longest side of a remote frame handed to the peer.
const MAX_SIDE: u32 = 640;
/// Remote frames per second handed to the peer.
const INCOMING_FPS: u64 = 2;
/// How often the local picture is pushed while the camera is on.
const OUTGOING_FPS: u64 = 10;
/// Largest local picture accepted (4K RGBA).
const MAX_OUTGOING_BYTES: usize = 3840 * 2160 * 4;

/// The writer of the call's video pipe, for the platform callbacks.
static OUT: OnceLock<SyncSender<Out>> = OnceLock::new();

/// The remote camera was turned on or off (from the platform callbacks).
pub fn remote_camera(enabled: bool) {
    if let Some(out) = OUT.get() {
        let _ = out.try_send(Out::RemoteCamera(enabled));
    }
}

/// A group call's participants changed (from the group update handler).
pub fn people(json: &str) {
    if let Some(out) = OUT.get() {
        // Participant updates matter more than frames: wait for room
        let _ = out.send(Out::People(json.to_string()));
    }
}

/// Messages for the peer.
enum Out {
    RemoteCamera(bool),
    Frame(u32, u32, Vec<u8>),
    People(String),
}

/// What the peer asked for, for the call's main loop.
pub enum Command {
    Camera(bool),
}

/// The video socket and the threads around it.
pub struct VideoPipe {
    out: SyncSender<Out>,
    picture: Arc<Mutex<Option<(u32, u32, Vec<u8>)>>>,
    camera_on: Arc<AtomicBool>,
    socket_path: PathBuf,
}

impl Drop for VideoPipe {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

impl VideoPipe {
    /// Bind the socket and start serving it. `commands` gets the peer's camera switches.
    pub fn new(socket_path: PathBuf, commands: mpsc::Sender<Command>) -> std::io::Result<Self> {
        let _ = std::fs::remove_file(&socket_path);
        let listener = UnixListener::bind(&socket_path)?;
        info!("video: listening on {}", socket_path.display());
        let (out, out_rx) = mpsc::sync_channel::<Out>(4);
        let _ = OUT.set(out.clone());
        let picture = Arc::new(Mutex::new(None));
        let pipe = VideoPipe {
            out,
            picture: picture.clone(),
            camera_on: Arc::new(AtomicBool::new(false)),
            socket_path,
        };
        thread::spawn(move || serve(listener, out_rx, picture, commands));
        Ok(pipe)
    }

    /// A sink for the remote video track.
    pub fn sink(&self) -> Box<dyn VideoSink> {
        Box::new(PipeSink {
            out: self.out.clone(),
            last: Arc::new(Mutex::new(None)),
        })
    }

    /// Push the local picture into `source` while the camera is on.
    pub fn start_pushing(&self, source: VideoSource) {
        let picture = self.picture.clone();
        let on = self.camera_on.clone();
        thread::spawn(move || {
            let tick = Duration::from_millis(1000 / OUTGOING_FPS);
            loop {
                thread::sleep(tick);
                if !on.load(Ordering::SeqCst) {
                    continue;
                }
                let frame = picture
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .map(|(w, h, rgba)| {
                        VideoFrame::copy_from_slice(*w, *h, VideoPixelFormat::Rgba, rgba)
                    });
                if let Some(frame) = frame {
                    source.push_frame(frame);
                }
            }
        });
    }

    pub fn set_camera(&self, on: bool) {
        self.camera_on.store(on, Ordering::SeqCst);
    }
}

/// Hands every remote frame, throttled and scaled, to the socket writer.
struct PipeSink {
    out: SyncSender<Out>,
    last: Arc<Mutex<Option<Instant>>>,
}

impl VideoSink for PipeSink {
    fn on_video_frame(&self, demux_id: u32, frame: VideoFrame) {
        if !crate::group::shows(demux_id) {
            return;
        }
        {
            let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
            if last.is_some_and(|t| t.elapsed() < Duration::from_millis(1000 / INCOMING_FPS)) {
                return;
            }
            *last = Some(Instant::now());
        }
        let frame = frame.apply_rotation();
        let (w, h) = fit(frame.width(), frame.height());
        if w == 0 || h == 0 {
            return;
        }
        let scaled = frame.scale(w, h);
        drop(frame);
        let mut rgba = vec![0u8; (w * h * 4) as usize];
        scaled.to_rgba(&mut rgba);
        match self.out.try_send(Out::Frame(w, h, rgba)) {
            Ok(()) | Err(TrySendError::Full(_)) => {}
            Err(TrySendError::Disconnected(_)) => {}
        }
    }

    fn box_clone(&self) -> Box<dyn VideoSink> {
        Box::new(PipeSink {
            out: self.out.clone(),
            last: self.last.clone(),
        })
    }
}

/// `(w, h)` scaled to at most `MAX_SIDE` on the long side, both even.
fn fit(w: u32, h: u32) -> (u32, u32) {
    let long = w.max(h);
    let (w, h) = if long > MAX_SIDE {
        (
            (w as u64 * MAX_SIDE as u64 / long as u64) as u32,
            (h as u64 * MAX_SIDE as u64 / long as u64) as u32,
        )
    } else {
        (w, h)
    };
    (w & !1, h & !1)
}

/// One peer at a time: a reader thread for its commands, and remote frames written here.
fn serve(
    listener: UnixListener,
    out_rx: Receiver<Out>,
    picture: Arc<Mutex<Option<(u32, u32, Vec<u8>)>>>,
    commands: mpsc::Sender<Command>,
) {
    let peer: Arc<Mutex<Option<UnixStream>>> = Arc::new(Mutex::new(None));
    {
        let peer = peer.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                info!("video: peer connected");
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                *peer.lock().unwrap_or_else(|e| e.into_inner()) = Some(stream);
                let picture = picture.clone();
                let commands = commands.clone();
                thread::spawn(move || read_commands(reader, &picture, &commands));
            }
        });
    }
    for msg in out_rx {
        let mut bytes = Vec::new();
        match msg {
            Out::RemoteCamera(on) => bytes.extend_from_slice(&[b'V', on as u8]),
            Out::Frame(w, h, rgba) => {
                bytes.push(b'F');
                bytes.extend_from_slice(&w.to_le_bytes());
                bytes.extend_from_slice(&h.to_le_bytes());
                bytes.extend_from_slice(&rgba);
            }
            Out::People(json) => {
                bytes.push(b'P');
                bytes.extend_from_slice(&(json.len() as u32).to_le_bytes());
                bytes.extend_from_slice(json.as_bytes());
            }
        }
        let mut guard = peer.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(stream) = guard.as_mut() {
            if let Err(e) = stream.write_all(&bytes) {
                warn!("video: write failed, dropping peer: {}", e);
                *guard = None;
            }
        }
    }
}

fn read_commands(
    mut stream: UnixStream,
    picture: &Mutex<Option<(u32, u32, Vec<u8>)>>,
    commands: &mpsc::Sender<Command>,
) {
    let mut kind = [0u8; 1];
    loop {
        match stream.read_exact(&mut kind) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                info!("video: peer disconnected");
                return;
            }
            Err(e) => {
                warn!("video: read failed: {}", e);
                return;
            }
        }
        match kind[0] {
            b'E' => {
                let mut on = [0u8; 1];
                if stream.read_exact(&mut on).is_err() {
                    return;
                }
                let _ = commands.send(Command::Camera(on[0] != 0));
            }
            b'F' => {
                let mut dims = [0u8; 8];
                if stream.read_exact(&mut dims).is_err() {
                    return;
                }
                let w = u32::from_le_bytes(dims[..4].try_into().unwrap_or_default());
                let h = u32::from_le_bytes(dims[4..].try_into().unwrap_or_default());
                let len = w as usize * h as usize * 4;
                if w == 0 || h == 0 || w % 2 == 1 || h % 2 == 1 || len > MAX_OUTGOING_BYTES {
                    warn!("video: bad frame size, dropping peer");
                    return;
                }
                let mut rgba = vec![0u8; len];
                if stream.read_exact(&mut rgba).is_err() {
                    return;
                }
                *picture.lock().unwrap_or_else(|e| e.into_inner()) = Some((w, h, rgba));
            }
            _ => {
                warn!("video: unknown message, dropping peer");
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fit_keeps_aspect_and_even_sides() {
        assert_eq!(fit(1280, 720), (640, 360));
        assert_eq!(fit(720, 1280), (360, 640));
        assert_eq!(fit(321, 241), (320, 240));
        assert_eq!(fit(1, 1), (0, 0));
    }
}
