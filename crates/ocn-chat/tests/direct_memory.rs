//! What a LAN direct transfer costs in memory (LAN direct transfer spec
//! §7.1, §10): the file streams through both sides chunk by chunk, so a
//! big one must not take more memory than a small one. A counting
//! allocator watches the whole process — both sides run in it.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{attachment_of, direct_world, inbound_file_row, picked, GROUP};
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_client::store::ATTACHMENT_READY;

const MIB: usize = 1024 * 1024;
/// Either transfer may grow the process by this much at most.
const PEAK_LIMIT: usize = 96 * MIB;
/// ...and the big one by this much more than the small one, at most.
const GROWTH_LIMIT: usize = 32 * MIB;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    let live = LIVE.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

// 1.80: an `unsafe fn` body is an unsafe block of its own.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let ptr = System.realloc(ptr, layout, new_size);
        if !ptr.is_null() {
            match new_size.checked_sub(layout.size()) {
                Some(by) => grew(by),
                None => {
                    LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
                }
            }
        }
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Byte `at` of a file `write_big` wrote for `seed`.
fn byte_at(at: usize, seed: u8) -> u8 {
    ((at % 251) as u8) ^ seed
}

/// A file of `len` bytes whose content depends on `seed`, written under
/// `dir` a mebibyte at a time: the file is never held in memory.
fn write_big(dir: &Path, name: &str, len: usize, seed: u8) -> PathBuf {
    let source = dir.join(name);
    let mut file = std::fs::File::create(&source).unwrap();
    let mut block = vec![0u8; MIB];
    for start in (0..len).step_by(MIB) {
        let want = (start + MIB).min(len) - start;
        for (offset, byte) in block.iter_mut().enumerate().take(want) {
            *byte = byte_at(start + offset, seed);
        }
        file.write_all(&block[..want]).unwrap();
    }
    source
}

/// Whether `path` holds exactly the `len` bytes `write_big` wrote for
/// `seed`, read a mebibyte at a time.
fn holds_the_file(path: &Path, len: usize, seed: u8) -> bool {
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut block = vec![0u8; MIB];
    let mut at = 0;
    while at < len {
        let want = (at + MIB).min(len) - at;
        if file.read_exact(&mut block[..want]).is_err() {
            return false;
        }
        if block[..want]
            .iter()
            .enumerate()
            .any(|(offset, byte)| *byte != byte_at(at + offset, seed))
        {
            return false;
        }
        at += want;
    }
    // Nothing after the last byte.
    file.read(&mut block[..1]).expect("the file reads") == 0
}

/// A wall-clock budget for driving a transfer: wide enough for the debug
/// profile, where the per-chunk crypto runs several times slower than
/// release and a 256 MiB pull takes about 90 s. The shared `drive`
/// fixture is bounded by rounds instead, and that bound is too tight
/// here — hence this local copy.
const DRIVE_BUDGET: Duration = Duration::from_secs(15 * 60);

/// Pump `svc` — the same rounds the shared `drive` fixture runs — until
/// `done` holds, but bounded by wall clock rather than by rounds, so a
/// slow debug-profile pull still finishes. Answers every event the loop
/// produced.
async fn drive_wide(
    svc: &mut ChatService,
    mut done: impl FnMut(&ChatService) -> bool,
    side: &str,
) -> Vec<ChatEvent> {
    let began = Instant::now();
    let notify = svc.transfer_notify();
    let mut seen = Vec::new();
    loop {
        seen.extend(svc.poll_transfers().await);
        if done(svc) {
            return seen;
        }
        if began.elapsed() >= DRIVE_BUDGET {
            panic!(
                "{side} not done after {:.0} s of driving",
                began.elapsed().as_secs_f64()
            );
        }
        tokio::select! {
            pushed = svc.recv_push() => {
                if let Some(envelope) = pushed {
                    seen.extend(svc.process_pushed_envelope(envelope).await.unwrap());
                }
            }
            _ = notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
}

/// Drive both sides at once until each is where its `done` says, via
/// [`drive_wide`]. Answers the events of A and of B.
async fn drive_both_wide<F, G>(
    a: &mut ChatService,
    b: &mut ChatService,
    done_a: F,
    done_b: G,
) -> (Vec<ChatEvent>, Vec<ChatEvent>)
where
    F: FnMut(&ChatService) -> bool,
    G: FnMut(&ChatService) -> bool,
{
    tokio::join!(
        drive_wide(a, done_a, "side A"),
        drive_wide(b, done_b, "side B")
    )
}

/// Send one file of `len` bytes from A to B over the LAN and check it
/// arrived whole. Answers how far above the memory in use when the send
/// began the process grew, in bytes.
async fn peak_above_start(dir: &Path, len: usize, seed: u8) -> usize {
    let mut world = direct_world(dir, true).await;
    let source = write_big(dir, "movie.bin", len, seed);
    let start = LIVE.load(Ordering::Relaxed);
    PEAK.store(start, Ordering::Relaxed);
    let (seq, _) = world
        .a
        .send_attachment(GROUP, picked("movie.bin", &source), &world.relays)
        .await
        .unwrap();
    let counted = |svc: &ChatService| attachment_of(svc, seq).received_by == 1;
    let (_a_events, _b_events) = drive_both_wide(
        &mut world.a,
        &mut world.b,
        counted,
        |svc| inbound_file_row(svc).is_some_and(|row| attachment_of(svc, row).state == ATTACHMENT_READY),
    )
    .await;
    let peak = PEAK.load(Ordering::Relaxed);
    let row = inbound_file_row(&world.b).expect("the file message landed");
    let kept = world.b.core().attachment_kept_path(row).unwrap().unwrap();
    assert!(holds_the_file(&kept, len, seed), "the whole file, byte for byte");
    peak.saturating_sub(start)
}

// Debug crypto is about ten times slower, so the 256 MiB pull outlasted a
// 15-minute budget in the full debug suite. The limits below hold in the
// release profile, where the same pull takes about 20 s.
#[cfg_attr(debug_assertions, ignore = "debug crypto is too slow for a 256 MiB pull; runs in the release profile")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bigger_file_costs_no_more_memory_than_a_small_one() {
    let small_dir = tempfile::tempdir().unwrap();
    let small = peak_above_start(small_dir.path(), 16 * MIB, 21).await;
    let big_dir = tempfile::tempdir().unwrap();
    let began = std::time::Instant::now();
    let big = peak_above_start(big_dir.path(), 256 * MIB, 22).await;
    let took = began.elapsed();
    // The spec expects about 30 MB/s and only asks to record it (spec
    // ★6): never a gate. The time covers the whole send, the kept copy
    // and the encryption included, so it understates the wire speed.
    eprintln!(
        "256 MiB in {:.1} s ({:.1} MB/s)",
        took.as_secs_f64(),
        256.0 * MIB as f64 / took.as_secs_f64() / 1_000_000.0
    );
    eprintln!("memory above the start: 16 MiB file {small} bytes, 256 MiB file {big} bytes");

    assert!(small < PEAK_LIMIT, "16 MiB file: {small} bytes");
    assert!(big < PEAK_LIMIT, "a 256 MiB file is streamed, not held: {big} bytes");
    assert!(
        big < small + GROWTH_LIMIT,
        "the peak grows with the file: 16 MiB cost {small} bytes, 256 MiB cost {big} bytes"
    );
}
