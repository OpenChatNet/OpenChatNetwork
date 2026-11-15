/// 冒烟测试互斥锁：真实多进程场景必须串行（端口段 41000..42000 唯一）。
pub static SMOKE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
