pub mod cli;
pub mod collect;
pub mod consistency;
pub mod discovery;
pub mod observe;
pub mod orchestrator;
pub mod report;
pub mod topology;
pub mod worker;

/// 全 crate 多进程测试共享的串行锁（M3.5.6 harness 纪律）：所有用固定
/// 端口段/真实进程的测试必须经此锁串行——每模块各持一把锁挡不住跨模块
/// 的端口冲突。
#[cfg(test)]
pub mod test_lock {
    pub static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
}
