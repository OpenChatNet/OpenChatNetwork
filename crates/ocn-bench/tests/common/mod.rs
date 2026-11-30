/// Smoke test mutex: real multi-process scenarios must be serial (the 41000..42000 port range is unique).
pub static SMOKE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
