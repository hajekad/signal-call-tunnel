//! Group calls: who is in the call, who spoke last, and whose camera the video pipe shows.
//!
//! The SFU forwards everyone's audio, which the audio device mixes into the pipe as usual.
//! Video comes per participant (by demux id); the pipe shows one camera at a time, the most
//! recent speaker's, and tells the peer who is in the call (see `video.rs`, message `P`).

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use ringrtc::core::group_call::RemoteDeviceState;

/// No camera picked yet: show nobody.
const NONE: u32 = u32::MAX;

static GROUP: AtomicBool = AtomicBool::new(false);
static JOIN_REQUESTED: AtomicBool = AtomicBool::new(false);
/// The SFU's authoritative remote-device list is empty.
static ALONE: AtomicBool = AtomicBool::new(false);
static FOCUS: AtomicU32 = AtomicU32::new(NONE);
/// Demux ids whose video to request from the SFU, set when the participants change
static VIDEO_WANTED: Mutex<Option<Vec<u32>>> = Mutex::new(None);

/// This tunnel runs a group call.
pub fn start() {
    GROUP.store(true, Ordering::SeqCst);
    ALONE.store(false, Ordering::SeqCst);
}

/// True once the SFU says nobody else is in the group call.
pub fn alone() -> bool {
    ALONE.load(Ordering::SeqCst)
}

pub fn is_group() -> bool {
    GROUP.load(Ordering::SeqCst)
}

/// join() was called, so leaving the joined state ends the call.
pub fn join_requested() {
    JOIN_REQUESTED.store(true, Ordering::SeqCst);
}

pub fn joined() -> bool {
    JOIN_REQUESTED.load(Ordering::SeqCst)
}

/// Whether frames from `demux_id` go to the video pipe.
pub fn shows(demux_id: u32) -> bool {
    !is_group() || FOCUS.load(Ordering::SeqCst) == demux_id
}

/// Video to ask the SFU for since the last look, if the participants changed.
pub fn take_video_wanted() -> Option<Vec<u32>> {
    VIDEO_WANTED.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// A user id (16 bytes) as a UUID string.
pub fn uuid(user_id: &[u8]) -> String {
    let hex: String = user_id.iter().map(|b| format!("{:02x}", b)).collect();
    if hex.len() != 32 {
        return hex;
    }
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The device to show: the latest speaker, or the first one to join.
fn focus(devices: &[RemoteDeviceState]) -> Option<&RemoteDeviceState> {
    devices
        .iter()
        .filter(|d| d.speaker_time.is_some())
        .max_by_key(|d| d.speaker_time)
        .or_else(|| devices.iter().min_by_key(|d| (d.added_time, d.demux_id)))
}

/// The participants changed (joined, left, spoke).
pub fn devices_changed(devices: &[RemoteDeviceState]) {
    ALONE.store(devices.is_empty(), Ordering::SeqCst);
    let focused = focus(devices);
    let demux = focused.map(|d| d.demux_id).unwrap_or(NONE);
    let before = FOCUS.swap(demux, Ordering::SeqCst);
    if before != demux {
        *VIDEO_WANTED.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(focused.map(|d| vec![d.demux_id]).unwrap_or_default());
    }
    let mut people: Vec<String> = devices.iter().map(|d| uuid(&d.user_id)).collect();
    people.sort();
    people.dedup();
    let speaker = devices
        .iter()
        .filter(|d| d.speaker_time.is_some())
        .max_by_key(|d| d.speaker_time)
        .map(|d| uuid(&d.user_id));
    crate::video::people(
        &serde_json::json!({
            "people": people,
            "speaker": speaker,
            "camera": focused.map(|d| uuid(&d.user_id)),
        })
        .to_string(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_remote_device_list_means_alone() {
        start();
        assert!(!alone());
        devices_changed(&[]);
        assert!(alone());
    }

    #[test]
    fn uuid_from_bytes() {
        let id: Vec<u8> = (0u8..16).collect();
        assert_eq!(uuid(&id), "00010203-0405-0607-0809-0a0b0c0d0e0f");
    }
}
