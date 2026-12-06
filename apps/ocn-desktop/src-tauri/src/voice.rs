//! Native macOS voice recording (`AVAudioRecorder` → mono 48 kbps AAC-LC `.m4a`).
//!
//! macOS WKWebView's `MediaRecorder` drops live `getUserMedia` tracks (0 bytes)
//! and records silence through `MediaStreamAudioDestinationNode`. Using
//! `AVAudioRecorder` directly produces a standard `audio/mp4` (`ftyp`) file and
//! real hardware dB levels while keeping Windows on WebView2 `MediaRecorder`.

#[cfg(target_os = "macos")]
mod platform {
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use block2::RcBlock;
    use objc2::rc::{autoreleasepool, Retained};
    use objc2::runtime::{AnyObject, Bool};
    use objc2::{class, msg_send};
    use objc2_foundation::{NSDictionary, NSError, NSNumber, NSString, NSURL};
    use rand::RngCore;

    use crate::protocol::CommandError;

    const AUTH_TIMEOUT: Duration = Duration::from_secs(5 * 60);
    /// `kAudioFormatMPEG4AAC` ('aac ')
    const AUDIO_FORMAT_MPEG4_AAC: u32 = 0x6161_6320;
    const SAMPLE_RATE_HZ: f64 = 44_100.0;
    const CHANNELS: i32 = 1;
    /// 48 kbps mono AAC-LC: clear speech, ~360 KB at 60 s (well under 512 KiB).
    const BIT_RATE_BPS: i32 = 48_000;

    #[link(name = "AVFoundation", kind = "framework")]
    extern "C" {
        static AVFormatIDKey: &'static NSString;
        static AVSampleRateKey: &'static NSString;
        static AVNumberOfChannelsKey: &'static NSString;
        static AVEncoderBitRateKey: &'static NSString;
        static AVMediaTypeAudio: &'static NSString;
    }

    enum Cmd {
        Start(mpsc::Sender<Result<(), CommandError>>),
        Level(mpsc::Sender<Option<f32>>),
        Stop(mpsc::Sender<Result<Vec<u8>, CommandError>>),
        Cancel(mpsc::Sender<()>),
    }

    struct Active {
        recorder: Retained<AnyObject>,
        path: PathBuf,
    }

    pub struct VoiceState {
        tx: mpsc::Sender<Cmd>,
    }

    impl VoiceState {
        pub fn new() -> Self {
            let (tx, rx) = mpsc::channel::<Cmd>();
            std::thread::Builder::new()
                .name("ocn-voice".into())
                .spawn(move || run_worker(rx))
                .expect("spawn voice worker thread");
            Self { tx }
        }

        pub fn start(&self) -> Result<(), CommandError> {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(Cmd::Start(reply_tx))
                .map_err(|_| CommandError::new("failed", "voice worker stopped"))?;
            reply_rx
                .recv()
                .map_err(|_| CommandError::new("failed", "voice worker dropped reply"))?
        }

        pub fn level(&self) -> Option<f32> {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx.send(Cmd::Level(reply_tx)).ok()?;
            reply_rx.recv().ok()?
        }

        pub fn stop(&self) -> Result<Vec<u8>, CommandError> {
            let (reply_tx, reply_rx) = mpsc::channel();
            self.tx
                .send(Cmd::Stop(reply_tx))
                .map_err(|_| CommandError::new("failed", "voice worker stopped"))?;
            reply_rx
                .recv()
                .map_err(|_| CommandError::new("failed", "voice worker dropped reply"))?
        }

        pub fn cancel(&self) {
            let (reply_tx, reply_rx) = mpsc::channel();
            if self.tx.send(Cmd::Cancel(reply_tx)).is_ok() {
                let _ = reply_rx.recv();
            }
        }
    }

    fn run_worker(rx: mpsc::Receiver<Cmd>) {
        let mut active: Option<Active> = None;
        while let Ok(cmd) = rx.recv() {
            autoreleasepool(|_| match cmd {
                Cmd::Start(reply) => {
                    // Clean up any leftover session before starting a new one.
                    if let Some(old) = active.take() {
                        discard_active(old);
                    }
                    match start_recording() {
                        Ok(rec) => {
                            active = Some(rec);
                            let _ = reply.send(Ok(()));
                        }
                        Err(err) => {
                            let _ = reply.send(Err(err));
                        }
                    }
                }
                Cmd::Level(reply) => {
                    let db = active.as_ref().map(|a| read_level(&a.recorder));
                    let _ = reply.send(db);
                }
                Cmd::Stop(reply) => {
                    let result = match active.take() {
                        Some(rec) => finish_active(rec),
                        None => Err(CommandError::new("failed", "no active recording")),
                    };
                    let _ = reply.send(result);
                }
                Cmd::Cancel(reply) => {
                    if let Some(old) = active.take() {
                        discard_active(old);
                    }
                    let _ = reply.send(());
                }
            });
        }
        if let Some(old) = active.take() {
            autoreleasepool(|_| discard_active(old));
        }
    }

    fn check_mic_permission() -> Result<(), CommandError> {
        unsafe {
            let media_type = AVMediaTypeAudio;
            // AVAuthorizationStatus: 0 = NotDetermined, 1 = Restricted, 2 = Denied, 3 = Authorized
            let status: isize = msg_send![
                class!(AVCaptureDevice),
                authorizationStatusForMediaType: media_type
            ];
            match status {
                3 => Ok(()),
                1 | 2 => Err(CommandError::new("denied", "microphone access denied")),
                0 => {
                    let (tx, rx) = mpsc::channel::<bool>();
                    let block = RcBlock::new(move |granted: Bool| {
                        let _ = tx.send(granted.as_bool());
                    });
                    let _: () = msg_send![
                        class!(AVCaptureDevice),
                        requestAccessForMediaType: media_type,
                        completionHandler: &*block
                    ];
                    match rx.recv_timeout(AUTH_TIMEOUT) {
                        Ok(true) => Ok(()),
                        _ => Err(CommandError::new("denied", "microphone access denied")),
                    }
                }
                _ => Err(CommandError::new(
                    "failed",
                    "unknown microphone permission status",
                )),
            }
        }
    }

    fn temp_m4a_path() -> PathBuf {
        let mut nonce = [0u8; 8];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let hex: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
        std::env::temp_dir().join(format!("ocn-voice-{}-{hex}.m4a", std::process::id()))
    }

    fn start_recording() -> Result<Active, CommandError> {
        let t0 = Instant::now();
        check_mic_permission()?;
        let t_auth = t0.elapsed();

        let path = temp_m4a_path();
        let path_str = path
            .to_str()
            .ok_or_else(|| CommandError::new("failed", "invalid temp path"))?;

        unsafe {
            let url = NSURL::fileURLWithPath(&NSString::from_str(path_str));
            let fmt = NSNumber::new_u32(AUDIO_FORMAT_MPEG4_AAC);
            let rate = NSNumber::new_f64(SAMPLE_RATE_HZ);
            let ch = NSNumber::new_i32(CHANNELS);
            let bitrate = NSNumber::new_i32(BIT_RATE_BPS);

            let keys: &[&NSString] = &[
                AVFormatIDKey,
                AVSampleRateKey,
                AVNumberOfChannelsKey,
                AVEncoderBitRateKey,
            ];
            let vals: &[&NSNumber] = &[&fmt, &rate, &ch, &bitrate];
            let settings = NSDictionary::from_slices(keys, vals);

            let alloc: *mut AnyObject = msg_send![class!(AVAudioRecorder), alloc];
            let mut err: *mut NSError = std::ptr::null_mut();
            let raw: *mut AnyObject = msg_send![
                alloc,
                initWithURL: &*url,
                settings: &*settings,
                error: &mut err
            ];
            let Some(recorder) = Retained::from_raw(raw) else {
                let msg = if !err.is_null() {
                    (*err).localizedDescription().to_string()
                } else {
                    "AVAudioRecorder init failed".into()
                };
                let _ = std::fs::remove_file(&path);
                tracing::warn!(error = %msg, "native voice: AVAudioRecorder init failed");
                return Err(CommandError::new("failed", msg));
            };
            let t_init = t0.elapsed();

            let _: () = msg_send![&*recorder, setMeteringEnabled: Bool::YES];
            // `record` implicitly prepares the recorder; calling `prepareToRecord`
            // separately adds avoidable HAL setup latency on macOS.
            let started: Bool = msg_send![&*recorder, record];
            if !started.as_bool() {
                let _ = std::fs::remove_file(&path);
                tracing::warn!("native voice: record returned false");
                return Err(CommandError::new("noDevice", "could not start recording"));
            }
            let t_rec = t0.elapsed();
            if t_rec > Duration::from_millis(300) {
                tracing::warn!(
                    auth_ms = t_auth.as_millis() as u64,
                    init_ms = t_init.as_millis() as u64,
                    total_ms = t_rec.as_millis() as u64,
                    "native voice: slow start"
                );
            }

            Ok(Active { recorder, path })
        }
    }

    fn read_level(recorder: &AnyObject) -> f32 {
        unsafe {
            let _: () = msg_send![recorder, updateMeters];
            let db: f32 = msg_send![recorder, averagePowerForChannel: 0isize];
            db
        }
    }

    fn finish_active(active: Active) -> Result<Vec<u8>, CommandError> {
        let Active { recorder, path } = active;
        unsafe {
            let _: () = msg_send![&*recorder, stop];
        }
        // Drop the recorder so CoreAudio flushes and finalizes the MP4 moov atom.
        drop(recorder);

        let bytes = std::fs::read(&path).map_err(|err| {
            tracing::warn!(error = %err, "native voice: failed to read temp m4a");
            CommandError::new("failed", "could not read recorded audio")
        });
        let _ = std::fs::remove_file(&path);
        bytes
    }

    fn discard_active(active: Active) {
        let Active { recorder, path } = active;
        unsafe {
            let _: () = msg_send![&*recorder, stop];
        }
        drop(recorder);
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use crate::protocol::CommandError;

    pub struct VoiceState;

    impl VoiceState {
        pub fn new() -> Self {
            Self
        }

        pub fn start(&self) -> Result<(), CommandError> {
            Err(CommandError::new(
                "unsupported",
                "native voice recorder is macOS only",
            ))
        }

        pub fn level(&self) -> Option<f32> {
            None
        }

        pub fn stop(&self) -> Result<Vec<u8>, CommandError> {
            Err(CommandError::new(
                "unsupported",
                "native voice recorder is macOS only",
            ))
        }

        pub fn cancel(&self) {}
    }
}

pub use platform::VoiceState;
