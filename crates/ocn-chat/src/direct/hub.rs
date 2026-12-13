//! One LAN direct pull at a time (spec 2026-12-12 §7.4), and the queue
//! behind it: the same shape as the relay transfer hub it sits beside.
use std::sync::Arc;
use std::time::{Duration, Instant};

use libp2p::PeerId;
use tokio::sync::{mpsc, Notify};

use ocn_client::direct::DirectInbound;

use super::pull::run_direct_pull;
use super::{DirectReport, DirectTarget};
use crate::transfer::ProgressGate;

/// Waiting rows are looked at again this often, whether or not anything
/// else changed (spec §7.1).
const RECHECK_EVERY: Duration = Duration::from_secs(60);
const SERVED_EVERY: Duration = Duration::from_millis(400);

/// The row the running pull is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PullRow {
    pub local_seq: u64,
    pub file_id: String,
    pub sender: PeerId,
}

pub struct DirectHub {
    reports: mpsc::UnboundedSender<DirectReport>,
    received: mpsc::UnboundedReceiver<DirectReport>,
    /// Shared with the relay transfer hub: one wake-up serves both.
    notify: Arc<Notify>,
    pull: Option<tokio::task::JoinHandle<()>>,
    /// Left behind when a job ends without its ending report (an abort, a panic).
    pull_row: Option<PullRow>,
    /// Whether the running job's ending report was handed out (or will never come).
    terminal_seen: bool,
    dirty: bool,
    last_look: Instant,
    served: mpsc::UnboundedSender<(u64, u64)>,
    /// Bytes this device handed to pullers, per own attachment row.
    served_rx: mpsc::UnboundedReceiver<(u64, u64)>,
    served_gate: ProgressGate,
    /// The node's inbound requests, forwarded here so one poll sees both halves.
    inbound: mpsc::UnboundedSender<DirectInbound>,
    inbound_rx: mpsc::UnboundedReceiver<DirectInbound>,
    /// What the probes of this device's own receivers found, per own row.
    probed: mpsc::UnboundedSender<(u64, bool)>,
    probed_rx: mpsc::UnboundedReceiver<(u64, bool)>,
}

impl DirectHub {
    pub fn new(notify: Arc<Notify>) -> Self {
        let (reports, received) = mpsc::unbounded_channel();
        let (served, served_rx) = mpsc::unbounded_channel();
        let (inbound, inbound_rx) = mpsc::unbounded_channel();
        let (probed, probed_rx) = mpsc::unbounded_channel();
        Self {
            inbound,
            inbound_rx,
            probed,
            probed_rx,
            reports,
            received,
            notify,
            pull: None,
            pull_row: None,
            terminal_seen: false,
            dirty: false,
            last_look: Instant::now(),
            served,
            served_rx,
            served_gate: ProgressGate::new(SERVED_EVERY),
        }
    }

    pub fn notify(&self) {
        self.notify.notify_one();
    }

    /// The bell itself, for an owner that rings it from a job of its own.
    pub fn notify_arc(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    /// Something may have changed for waiting rows.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    pub fn take_dirty(&mut self) -> bool {
        std::mem::take(&mut self.dirty)
    }

    pub fn pull_running(&self) -> bool {
        self.pull.is_some()
    }

    /// Start the pull of `target`, or mark the queue dirty when one runs.
    pub fn start_pull(&mut self, rpc: ocn_client::node::ClientSender, target: DirectTarget, dir: std::path::PathBuf) {
        if self.pull.is_some() {
            self.dirty = true;
            return;
        }
        let row = PullRow { local_seq: target.local_seq, file_id: target.file_id.clone(), sender: target.sender };
        let (reports, notify) = (self.reports.clone(), Arc::clone(&self.notify));
        self.attach(tokio::spawn(run_direct_pull(rpc, target, reports, notify, dir)), row);
    }

    /// Run `job` as the pull for `row`.
    fn attach(&mut self, job: tokio::task::JoinHandle<()>, row: PullRow) {
        self.pull = Some(job);
        self.pull_row = Some(row);
        self.terminal_seen = false;
    }

    /// Stop the running pull; answers its row, if one ran. An aborted job
    /// reports nothing.
    pub fn abort_pull(&mut self) -> Option<PullRow> {
        let job = self.pull.take()?;
        job.abort();
        self.terminal_seen = true;
        self.pull_row.take()
    }

    /// Reap a job that ended. Its row stays until `dangling_row` hands it over.
    pub fn settle(&mut self) {
        if self.pull.as_ref().is_some_and(|job| job.is_finished()) {
            let _ = self.pull.take();
        }
    }

    /// The row of a job that ended before its ending report was handed
    /// out (a panic); once per job.
    pub fn dangling_row(&mut self) -> Option<PullRow> {
        if self.pull.is_some() || self.terminal_seen {
            return None;
        }
        self.terminal_seen = true;
        self.pull_row.take()
    }

    /// The next report, oldest first.
    pub fn take_report(&mut self) -> Option<DirectReport> {
        let report = self.received.try_recv().ok()?;
        if matches!(report, DirectReport::Done { .. } | DirectReport::Stopped { .. }) {
            self.terminal_seen = true;
        }
        Some(report)
    }

    /// Where the pullers this device answers report the bytes they took.
    pub fn served_sender(&self) -> mpsc::UnboundedSender<(u64, u64)> {
        self.served.clone()
    }

    /// The bytes served since the last call, handed over at most once per interval.
    pub fn take_served(&mut self) -> Vec<(u64, u64)> {
        if !self.served_gate.due() {
            return Vec::new();
        }
        let mut taken = Vec::new();
        while let Ok(served) = self.served_rx.try_recv() {
            taken.push(served);
        }
        taken
    }

    /// Where a probe of this device's own receiver reports what it found.
    pub fn probe_sender(&self) -> mpsc::UnboundedSender<(u64, bool)> {
        self.probed.clone()
    }

    /// The probe answers since the last call: the own row, and whether its
    /// receiver is on this LAN.
    pub fn take_probed(&mut self) -> Vec<(u64, bool)> {
        let mut taken = Vec::new();
        while let Ok(probed) = self.probed_rx.try_recv() {
            taken.push(probed);
        }
        taken
    }

    /// Hand the node's inbound requests to this hub, waking the pump on each.
    pub fn forward(&self, mut node: mpsc::UnboundedReceiver<DirectInbound>) {
        let inbound = self.inbound.clone();
        let notify = Arc::clone(&self.notify);
        tokio::spawn(async move {
            while let Some(request) = node.recv().await {
                if inbound.send(request).is_err() {
                    break;
                }
                notify.notify_one();
            }
        });
    }

    /// The next inbound request, if one is waiting.
    pub fn next_inbound(&mut self) -> Option<DirectInbound> {
        self.inbound_rx.try_recv().ok()
    }

    /// Whether waiting rows are due for another look.
    pub fn recheck_due(&mut self) -> bool {
        if self.last_look.elapsed() < RECHECK_EVERY {
            return false;
        }
        self.last_look = Instant::now();
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::direct::DirectStop;
    use tokio::sync::Notify;

    fn row() -> PullRow {
        PullRow { local_seq: 7, file_id: "abc".into(), sender: PeerId::random() }
    }

    #[tokio::test]
    async fn a_stopped_job_leaves_its_row_for_the_owner() {
        // An aborted or panicked job sends no report: the row must still reach the owner once.
        let mut hub = DirectHub::new(Arc::new(Notify::new()));
        assert!(!hub.pull_running());
        hub.attach(tokio::spawn(async {}), row());
        assert!(hub.pull_running());
        tokio::task::yield_now().await;
        assert!(!hub.recheck_due(), "a fresh hub is not due yet");
        hub.settle();
        assert!(!hub.pull_running());
        assert_eq!(hub.dangling_row().map(|row| row.local_seq), Some(7));
        assert_eq!(hub.dangling_row(), None, "handed over once");
    }

    #[tokio::test]
    async fn a_job_that_reported_is_not_reported_stopped_again() {
        let mut hub = DirectHub::new(Arc::new(Notify::new()));
        let reports = hub.reports.clone();
        reports
            .send(DirectReport::Stopped { local_seq: 7, file_id: "abc".into(), stop: DirectStop::NotOnLan })
            .unwrap();
        hub.attach(tokio::spawn(async {}), row());
        assert!(matches!(hub.take_report(), Some(DirectReport::Stopped { .. })));
        tokio::task::yield_now().await;
        hub.settle();
        assert_eq!(hub.dangling_row(), None, "its ending report was handed out already");
    }

    #[tokio::test]
    async fn a_second_pull_while_one_runs_only_marks_the_queue_dirty() {
        let mut hub = DirectHub::new(Arc::new(Notify::new()));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        hub.attach(tokio::spawn(async move { let _ = done_rx.await; }), row());
        hub.mark_dirty();
        assert!(hub.take_dirty());
        assert!(!hub.take_dirty());
        assert_eq!(hub.abort_pull().map(|row| row.local_seq), Some(7));
        assert!(!hub.pull_running());
        let _ = done_tx.send(());
    }
}
