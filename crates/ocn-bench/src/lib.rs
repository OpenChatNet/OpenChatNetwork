pub mod cli;
pub mod collect;
pub mod consistency;
pub mod discovery;
pub mod observe;
pub mod orchestrator;
pub mod report;
pub mod topology;
pub mod worker;

/// Serial lock shared by all multi-process tests in the crate (M3.5.6 harness
/// discipline): every test using fixed port ranges / real processes must go through
/// this lock to serialize — one lock per module cannot prevent cross-module port
/// conflicts.
#[cfg(test)]
pub mod test_lock {
    pub static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
}
