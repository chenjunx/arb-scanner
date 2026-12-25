use async_trait::async_trait;
use log::info;

use crate::report::channel::ReportChannel;
use crate::report::types::{Report, ReportSectionOutput};

/// 最简单的 channel 实现：把生成的报告与即时通知输出到本地日志。
pub struct LogChannel;

#[async_trait]
impl ReportChannel for LogChannel {
    async fn send(&self, report: &Report) -> anyhow::Result<()> {
        info!("report: generated_at_ms={}", report.generated_at_ms);
        for section in &report.sections {
            info!("report[{}]:\n{}", section.title, section.body);
        }
        Ok(())
    }

    async fn send_notification(
        &self,
        source_id: &str,
        at_ms: u64,
        section: &ReportSectionOutput,
    ) -> anyhow::Result<()> {
        info!(
            "notification[{source_id}] at_ms={at_ms} title={:?}:\n{}",
            section.title, section.body
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn send_and_notification_succeed() {
        let section = ReportSectionOutput {
            title: "t".to_string(),
            body: "b".to_string(),
        };
        let report = Report {
            generated_at_ms: 1,
            sections: vec![section.clone()],
        };
        assert!(LogChannel.send(&report).await.is_ok());
        assert!(LogChannel.send_notification("s1", 1, &section).await.is_ok());
    }
}
