use async_trait::async_trait;

use super::types::{Report, ReportSectionOutput};

/// 报告与通知输出渠道的扩展点：日志、邮箱、Telegram/钉钉等都可以实现该 trait 接入，
/// `ReportTracker` 生成定期报告或收到即时通知后会依次调用所有注册的 channel。
#[async_trait]
pub trait ReportChannel: Send + Sync {
    /// 发送定期汇总报告。
    async fn send(&self, report: &Report) -> anyhow::Result<()>;

    /// 发送即时通知（默认包装为单节 `Report` 委托给 [`Self::send`]，具体渠道可定制更紧凑的版式）。
    async fn send_notification(
        &self,
        _source_id: &str,
        at_ms: u64,
        section: &ReportSectionOutput,
    ) -> anyhow::Result<()> {
        let report = Report {
            generated_at_ms: at_ms,
            sections: vec![section.clone()],
        };
        self.send(&report).await
    }
}
