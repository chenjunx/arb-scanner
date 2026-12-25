use rust_decimal::Decimal;

pub const HOUR_MS: u64 = 3_600_000;

/// [`super::MarketDataProvider::klines`] 支持的 K 线周期。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KlineInterval {
    M5,
    H1,
}

impl KlineInterval {
    pub fn millis(self) -> u64 {
        match self {
            KlineInterval::M5 => 5 * 60_000,
            KlineInterval::H1 => HOUR_MS,
        }
    }
}

/// 一根 K 线里策略用到的字段：开盘时间(毫秒)、收盘价(交易所原始报价，
/// 没有按合约乘数换算)和成交量。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Kline {
    pub open_time_ms: u64,
    pub close: Decimal,
    /// 成交量，单位因交易所而异(币数或张数)，只用来判断这根 K 线有没有成交。
    pub volume: Decimal,
}

/// 按开盘时间升序去重，剔除 `open_time + 周期 > now` 的未收盘 K 线，最后只保留
/// 最近 `limit` 根。实现 [`super::MarketDataProvider::klines`] 时向交易所多要 1 根，
/// 再交给这个函数处理。
pub(crate) fn closed_klines(mut klines: Vec<Kline>, interval: KlineInterval, now_ms: u64, limit: usize) -> Vec<Kline> {
    klines.sort_by_key(|k| k.open_time_ms);
    klines.dedup_by_key(|k| k.open_time_ms);
    klines.retain(|k| k.open_time_ms + interval.millis() <= now_ms);
    let skip = klines.len().saturating_sub(limit);
    klines.split_off(skip)
}

/// [`super::MarketDataProvider::klines_range`] 的收尾：按开盘时间升序去重，只保留
/// `[start_ms, end_ms]` 内且 `open_time + 周期 <= now` 的已收盘 K 线。
pub(crate) fn closed_klines_in_range(
    mut klines: Vec<Kline>,
    interval: KlineInterval,
    now_ms: u64,
    start_ms: u64,
    end_ms: u64,
) -> Vec<Kline> {
    klines.sort_by_key(|k| k.open_time_ms);
    klines.dedup_by_key(|k| k.open_time_ms);
    klines.retain(|k| k.open_time_ms >= start_ms && k.open_time_ms <= end_ms && k.open_time_ms + interval.millis() <= now_ms);
    klines
}

/// 翻页拉区间 K 线时的页数上限，防止交易所一直返回满页时死循环。按最小的
/// 单页 100 根(OKX history-candles)算，400 页 = 40000 根 1h，够 4 年多。
pub(crate) const RANGE_MAX_PAGES: usize = 400;

#[cfg(test)]
mod tests {
    use super::*;

    fn kline(open_time_ms: u64) -> Kline {
        Kline { open_time_ms, close: Decimal::ONE, volume: Decimal::ONE }
    }

    #[test]
    fn closed_klines_drops_unclosed_bar_and_keeps_latest() {
        let now = 10 * HOUR_MS + 5_000;
        let klines = vec![kline(10 * HOUR_MS), kline(7 * HOUR_MS), kline(9 * HOUR_MS), kline(8 * HOUR_MS), kline(9 * HOUR_MS)];
        let closed = closed_klines(klines, KlineInterval::H1, now, 2);
        assert_eq!(closed, vec![kline(8 * HOUR_MS), kline(9 * HOUR_MS)]);
    }

    #[test]
    fn closed_klines_keeps_bar_closing_exactly_now() {
        let closed = closed_klines(vec![kline(0), kline(HOUR_MS)], KlineInterval::H1, HOUR_MS, 10);
        assert_eq!(closed, vec![kline(0)]);
    }

    #[test]
    fn closed_klines_uses_interval_length() {
        let m5 = KlineInterval::M5.millis();
        let closed = closed_klines(vec![kline(0), kline(m5), kline(2 * m5)], KlineInterval::M5, 2 * m5 + 1, 10);
        assert_eq!(closed, vec![kline(0), kline(m5)]);
    }

    #[test]
    fn closed_klines_in_range_filters_both_ends_and_open_bar() {
        let klines = vec![kline(3 * HOUR_MS), kline(0), kline(HOUR_MS), kline(2 * HOUR_MS), kline(HOUR_MS), kline(4 * HOUR_MS)];
        let closed = closed_klines_in_range(klines, KlineInterval::H1, 4 * HOUR_MS + 1, HOUR_MS, 10 * HOUR_MS);
        assert_eq!(closed, vec![kline(HOUR_MS), kline(2 * HOUR_MS), kline(3 * HOUR_MS)]);
    }
}
