use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{FutureExt, StreamExt};
use log::warn;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::market_data::now_ms;
use crate::topic::{BoxTopicStream, Topic, TopicBus};

use super::channel::ReportChannel;
use super::event::ReportEvent;
use super::section::ReportSection;
use super::types::{Report, ReportSectionOutput};

/// 独立常驻服务：
/// 1. 定期（当 `interval` 为 `Some` 时）把所有注册的 `ReportSection` 与策略 `Snapshot`
///    汇总成一份 `Report`，依次分发给所有注册的 `ReportChannel`；
/// 2. 订阅 `Topic::report()` 时，收到 `ReportEvent::Notification` 立即异步分发给所有
///    `ReportChannel`，并在收到退出信号时把缓冲区中剩余即时通知全部排空后再退出。
pub struct ReportTracker {
    core: Core,
    events: Option<BoxTopicStream<ReportEvent>>,
}

struct Core {
    sections: Vec<Arc<dyn ReportSection>>,
    channels: Vec<Arc<dyn ReportChannel>>,
    interval: Option<Duration>,
}

/// 某个策略最新一份快照：`(发布时间, 内容)`。
type Snapshots = BTreeMap<String, (u64, ReportSectionOutput)>;

impl ReportTracker {
    pub fn new(
        sections: Vec<Arc<dyn ReportSection>>,
        channels: Vec<Arc<dyn ReportChannel>>,
        interval: Duration,
    ) -> Self {
        let periodic = (!interval.is_zero()).then_some(interval);
        Self {
            core: Core {
                sections,
                channels,
                interval: periodic,
            },
            events: None,
        }
    }

    /// 构造仅处理 `ReportEvent::Notification` 即时通知的追踪器（不触发定期汇总定时器）。
    pub fn instant_only(channels: Vec<Arc<dyn ReportChannel>>) -> Self {
        Self {
            core: Core {
                sections: Vec::new(),
                channels,
                interval: None,
            },
            events: None,
        }
    }

    /// 订阅 `Topic::report()` 接收策略快照与即时通知。订阅在这里同步完成：总线对没有订阅者
    /// 的消息直接丢弃，所以必须在策略开始发布之前调用。
    pub fn with_bus(mut self, bus: &TopicBus) -> Self {
        self.events = Some(bus.subscribe(Topic::report()));
        self
    }

    pub fn spawn(self) -> JoinHandle<()> {
        let (_tx, rx) = watch::channel(false);
        self.spawn_with_shutdown(rx)
    }

    /// 启动后台任务，并在 `shutdown_rx` 变为 `true` 时排空队列中所有已发布的即时通知后优雅退出。
    pub fn spawn_with_shutdown(self, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        let ReportTracker { core, mut events } = self;
        tokio::spawn(async move {
            let mut ticker = core.interval.map(tokio::time::interval);
            let mut snapshots = Snapshots::new();
            let mut shutdown_closed = false;

            loop {
                tokio::select! {
                    biased;
                    event = next_event(&mut events) => match event {
                        Some(ReportEvent::Snapshot { source_id, at_ms, section }) => {
                            snapshots.insert(source_id, (at_ms, section));
                        }
                        Some(ReportEvent::Notification { source_id, at_ms, section }) => {
                            core.dispatch_notification(&source_id, at_ms, &section).await;
                        }
                        None => {
                            events = None;
                            if ticker.is_none() {
                                break;
                            }
                        }
                    },
                    res = shutdown_rx.changed(), if !shutdown_closed => {
                        match res {
                            Ok(()) if *shutdown_rx.borrow_and_update() => {
                                drain_pending_events(&core, &mut events, &mut snapshots).await;
                                break;
                            }
                            Ok(()) => {}
                            Err(_) => shutdown_closed = true,
                        }
                    },
                    _ = next_tick(&mut ticker) => core.generate_and_dispatch(&snapshots).await,
                }
            }
        })
    }
}

async fn drain_pending_events(
    core: &Core,
    events: &mut Option<BoxTopicStream<ReportEvent>>,
    snapshots: &mut Snapshots,
) {
    let Some(stream) = events.as_mut() else {
        return;
    };
    while let Some(item) = stream.next().now_or_never() {
        match item {
            Some((_, ReportEvent::Snapshot { source_id, at_ms, section })) => {
                snapshots.insert(source_id, (at_ms, section));
            }
            Some((_, ReportEvent::Notification { source_id, at_ms, section })) => {
                core.dispatch_notification(&source_id, at_ms, &section).await;
            }
            None => break,
        }
    }
}

impl Core {
    async fn dispatch_notification(
        &self,
        source_id: &str,
        at_ms: u64,
        section: &ReportSectionOutput,
    ) {
        for channel in &self.channels {
            if let Err(err) = channel.send_notification(source_id, at_ms, section).await {
                warn!("report: channel failed to send notification ({source_id}): {err:#}");
            }
        }
    }

    async fn generate_and_dispatch(&self, snapshots: &Snapshots) {
        let report = self.generate(snapshots);
        for channel in &self.channels {
            if let Err(err) = channel.send(&report).await {
                warn!("report: channel failed to send report: {err:#}");
            }
        }
    }

    fn generate(&self, snapshots: &Snapshots) -> Report {
        let now = now_ms();
        let mut sections: Vec<ReportSectionOutput> = self
            .sections
            .iter()
            .map(|s| ReportSectionOutput {
                title: s.title().to_string(),
                body: s.render(),
            })
            .collect();
        let stale_after_ms = self
            .interval
            .map(|iv| iv.as_millis() as u64 * 2)
            .unwrap_or(u64::MAX);
        for (at_ms, section) in snapshots.values() {
            let age_ms = now.saturating_sub(*at_ms);
            let stale = if age_ms > stale_after_ms { " [过期]" } else { "" };
            sections.push(ReportSectionOutput {
                title: format!("{} ({}s前{stale})", section.title, age_ms / 1000),
                body: section.body.clone(),
            });
        }
        Report {
            generated_at_ms: now,
            sections,
        }
    }
}

async fn next_event(events: &mut Option<BoxTopicStream<ReportEvent>>) -> Option<ReportEvent> {
    match events {
        Some(stream) => stream.next().await.map(|(_, event)| event),
        None => std::future::pending().await,
    }
}

async fn next_tick(ticker: &mut Option<tokio::time::Interval>) {
    match ticker {
        Some(t) => {
            t.tick().await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use super::*;

    struct FixedSection;
    impl ReportSection for FixedSection {
        fn title(&self) -> &str {
            "fixed"
        }
        fn render(&self) -> String {
            "body".to_string()
        }
    }

    struct CountingChannel {
        calls: AtomicUsize,
        last_report_sections: Mutex<usize>,
    }

    #[async_trait]
    impl ReportChannel for CountingChannel {
        async fn send(&self, report: &Report) -> anyhow::Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            *self.last_report_sections.lock().unwrap() = report.sections.len();
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spawn_ticks_and_dispatches_to_channel() {
        let channel = Arc::new(CountingChannel {
            calls: AtomicUsize::new(0),
            last_report_sections: Mutex::new(0),
        });
        let tracker = ReportTracker::new(
            vec![Arc::new(FixedSection)],
            vec![channel.clone()],
            Duration::from_secs(10),
        );
        let handle = tracker.spawn();

        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;

        assert_eq!(channel.calls.load(Ordering::SeqCst), 2);
        assert_eq!(*channel.last_report_sections.lock().unwrap(), 1);
        handle.abort();
    }

    struct FailingChannel;
    #[async_trait]
    impl ReportChannel for FailingChannel {
        async fn send(&self, _report: &Report) -> anyhow::Result<()> {
            anyhow::bail!("boom")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_failing_channel_does_not_block_others() {
        let ok_channel = Arc::new(CountingChannel {
            calls: AtomicUsize::new(0),
            last_report_sections: Mutex::new(0),
        });
        let tracker = ReportTracker::new(
            vec![Arc::new(FixedSection)],
            vec![Arc::new(FailingChannel), ok_channel.clone()],
            Duration::from_secs(5),
        );
        let handle = tracker.spawn();

        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::task::yield_now().await;

        assert_eq!(ok_channel.calls.load(Ordering::SeqCst), 1);
        handle.abort();
    }

    struct RecordingChannel {
        reports: Mutex<Vec<Report>>,
        notifications: Mutex<Vec<(String, String, String)>>,
    }

    impl RecordingChannel {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                reports: Mutex::new(Vec::new()),
                notifications: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl ReportChannel for RecordingChannel {
        async fn send(&self, report: &Report) -> anyhow::Result<()> {
            self.reports.lock().unwrap().push(Report {
                generated_at_ms: report.generated_at_ms,
                sections: report.sections.clone(),
            });
            Ok(())
        }

        async fn send_notification(
            &self,
            source_id: &str,
            _at_ms: u64,
            section: &ReportSectionOutput,
        ) -> anyhow::Result<()> {
            self.notifications.lock().unwrap().push((
                source_id.to_string(),
                section.title.clone(),
                section.body.clone(),
            ));
            Ok(())
        }
    }

    fn snapshot(id: &str, at_ms: u64, body: &str) -> ReportEvent {
        ReportEvent::Snapshot {
            source_id: id.to_string(),
            at_ms,
            section: ReportSectionOutput {
                title: id.to_string(),
                body: body.to_string(),
            },
        }
    }

    async fn tick(secs: u64) {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(secs)).await;
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn snapshots_keep_only_latest_per_strategy() {
        let bus = TopicBus::new();
        let channel = RecordingChannel::new();
        let handle = ReportTracker::new(
            vec![Arc::new(FixedSection)],
            vec![channel.clone()],
            Duration::from_secs(10),
        )
        .with_bus(&bus)
        .spawn();

        let now = now_ms();
        bus.publish(Topic::report(), snapshot("s1", now, "old"));
        bus.publish(Topic::report(), snapshot("s1", now, "new"));
        bus.publish(Topic::report(), snapshot("s2", now, "other"));
        tick(10).await;

        let reports = channel.reports.lock().unwrap();
        let sections = &reports.last().unwrap().sections;
        assert_eq!(sections.len(), 3, "fixed + s1 + s2");
        assert_eq!(sections[0].title, "fixed");
        assert!(sections[1].title.starts_with("s1 ("));
        assert_eq!(sections[1].body, "new");
        assert_eq!(sections[2].body, "other");
        assert!(!sections[1].title.contains("过期"));
        handle.abort();
    }

    #[tokio::test]
    async fn instant_notifications_dispatch_immediately_and_drain_on_shutdown() {
        let bus = TopicBus::new();
        let channel = RecordingChannel::new();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = ReportTracker::instant_only(vec![channel.clone()])
            .with_bus(&bus)
            .spawn_with_shutdown(shutdown_rx);

        bus.publish(Topic::report(), ReportEvent::notification("strat", "start", "online"));
        bus.publish(Topic::report(), ReportEvent::notification("strat", "stop", "offline"));
        shutdown_tx.send_replace(true);
        handle.await.unwrap();

        let got = channel.notifications.lock().unwrap();
        assert_eq!(
            *got,
            vec![
                ("strat".to_string(), "start".to_string(), "online".to_string()),
                ("strat".to_string(), "stop".to_string(), "offline".to_string()),
            ]
        );
        assert!(channel.reports.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn stale_snapshot_is_marked() {
        let bus = TopicBus::new();
        let channel = RecordingChannel::new();
        let handle = ReportTracker::new(vec![], vec![channel.clone()], Duration::from_secs(10))
            .with_bus(&bus)
            .spawn();

        bus.publish(Topic::report(), snapshot("s1", 0, "ancient"));
        tick(10).await;

        let reports = channel.reports.lock().unwrap();
        assert_eq!(reports.last().unwrap().sections.len(), 1);
        assert!(reports.last().unwrap().sections[0].title.contains("[过期]"));
        handle.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn without_bus_no_strategy_sections() {
        let bus = TopicBus::new();
        let channel = RecordingChannel::new();
        let handle = ReportTracker::new(
            vec![Arc::new(FixedSection)],
            vec![channel.clone()],
            Duration::from_secs(10),
        )
        .spawn();

        bus.publish(Topic::report(), snapshot("s1", now_ms(), "ignored"));
        tick(10).await;

        let reports = channel.reports.lock().unwrap();
        assert_eq!(reports.last().unwrap().sections.len(), 1);
        handle.abort();
    }
}
