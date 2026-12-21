use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use log::{debug, error, warn};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::accounting::{FundingIncomeRecord, PerpAccountBalance, PerpPositionDetail};
use crate::market_data::now_ms;
use crate::net::connect_tcp;
use crate::order_manager::OrderManager;
use crate::order_manager::stream::{ExchangeOrderUpdate, OrderStreamSource};
use crate::types::{Symbol, Venue};

use super::OrderProvider;
use super::contract_size::ContractSizeCache;
use super::types::{
    LimitIocOrderRequest, LimitOrderRequest, MarginMode, MarketOrderRequest, OrderAmount, OrderResult, OrderSide,
    OrderStatus,
};

const HOST: &str = "https://api.gateio.ws";
const API_PREFIX: &str = "/api/v4";
const WS_HOST: &str = "fx-ws.gateio.ws";
const WS_PORT: u16 = 443;
const WS_URL: &str = "wss://fx-ws.gateio.ws/v4/ws/usdt";
const MIN_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// 私有订单流可能很久没有推送，定时发应用层 `futures.ping` 保活。
const WS_PING_INTERVAL: Duration = Duration::from_secs(15);
/// Gate 自定义单号前缀，见 [`gate_client_order_id`]。
const CLIENT_ID_PREFIX: &str = "t-";

/// Gate.io USDT 本位永续下单客户端(`/futures/usdt/*`)。凭证和现货共用
/// `GATE_API_KEY`/`GATE_API_SECRET`。签名算法和 `order::gate` 完全相同，按既有
/// 约定各文件独立一份。
///
/// 对外(下单请求、成交结果、持仓)的数量单位是**币**，和系统其它部分一致；
/// Gate 接口的单位是**张**(1 张 = `quanto_multiplier` 个币)，换算只在这一层
/// 做，见 [`ContractSizeCache`]。下单量换算后必须是整数张；方向用 `size` 的
/// 正负表示(买正卖负)。要求账户是单向持仓模式，杠杆/保证金模式由用户在交易所
/// 预先设置好，这里不修改。
pub struct GateFuturesOrderProvider {
    venue: Venue,
    api_key: String,
    api_secret: String,
    http: reqwest::Client,
    contract_sizes: Arc<ContractSizeCache>,
}

impl GateFuturesOrderProvider {
    pub fn new(
        venue: Venue,
        api_key: String,
        api_secret: String,
        contract_sizes: Arc<ContractSizeCache>,
        proxy: Option<&str>,
    ) -> anyhow::Result<Self> {
        let http = build_http_client(proxy)?;
        Ok(Self { venue, api_key, api_secret, http, contract_sizes })
    }

    pub fn from_env(venue: Venue, contract_sizes: Arc<ContractSizeCache>, proxy: Option<&str>) -> anyhow::Result<Self> {
        let api_key = std::env::var("GATE_API_KEY").context("GATE_API_KEY not set")?;
        let api_secret = std::env::var("GATE_API_SECRET").context("GATE_API_SECRET not set")?;
        Self::new(venue, api_key, api_secret, contract_sizes, proxy)
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &str,
        body: Option<serde_json::Value>,
    ) -> anyhow::Result<String> {
        signed_request(&self.http, &self.api_key, &self.api_secret, method, path, query, body).await
    }

    /// `GET /futures/usdt/account_book?type=fund`：该合约从 `start_time_ms` 起的资金费
    /// 流水，供 `accounting::FundingFeeTracker` 使用。
    ///
    /// Gate 流水 `id` 不保证在同一合约内单调递增，`tran_id` 统一用结算时间(毫秒)——
    /// 同一合约每个结算时点只有一条资金费记录。`limit=1000` 足够覆盖默认 7 天回溯
    /// (最密 1h 结算一次也只有 168 条)，不分页。
    pub(crate) async fn funding_history(
        &self,
        symbol: &Symbol,
        start_time_ms: Option<u64>,
    ) -> anyhow::Result<Vec<FundingIncomeRecord>> {
        let mut query = format!("contract={}&type=fund&limit=1000", gate_contract(symbol));
        if let Some(start) = start_time_ms {
            query.push_str(&format!("&from={}", start / 1000));
        }
        let text = self.signed_request(reqwest::Method::GET, "/futures/usdt/account_book", &query, None).await?;
        parse_funding_history(&text, symbol, start_time_ms)
    }

    /// `GET /futures/usdt/my_trades?contract=&order=` 按订单号查逐笔成交明细，汇总
    /// 真实 USDT 手续费。仅在 `query_order` 发现订单已有成交时调用；失败不影响
    /// `query_order` 返回订单状态本身。
    async fn query_order_fee(
        &self,
        symbol: &Symbol,
        exchange_order_id: &str,
    ) -> anyhow::Result<(Option<Decimal>, Option<String>)> {
        let query = format!("contract={}&order={exchange_order_id}", gate_contract(symbol));
        let text = self.signed_request(reqwest::Method::GET, "/futures/usdt/my_trades", &query, None).await?;
        parse_my_trades_fee(&text, exchange_order_id)
    }

    /// `GET /futures/usdt/accounts`：读取 USDT 合约账户余额与总净值快照。
    pub(crate) async fn account_balance(&self) -> anyhow::Result<PerpAccountBalance> {
        let text = self.signed_request(reqwest::Method::GET, "/futures/usdt/accounts", "", None).await?;
        parse_account_balance(&text)
    }

    /// `GET /futures/usdt/positions?holding=true`：批量读取当前活跃持仓详情并把张数换算为币数。
    pub(crate) async fn position_details(&self) -> anyhow::Result<Vec<PerpPositionDetail>> {
        let text = self
            .signed_request(reqwest::Method::GET, "/futures/usdt/positions", "holding=true", None)
            .await?;
        let raw_list = parse_position_details_raw(&text)?;
        let mut out = Vec::with_capacity(raw_list.len());
        for (mut item, contracts) in raw_list {
            item.net_qty = self.contract_sizes.from_contracts(&item.symbol, contracts).await?;
            out.push(item);
        }
        Ok(out)
    }

    /// `GET /futures/usdt/accounts`：只读核验单向持仓模式（`in_dual_mode == false`）。
    pub(crate) async fn verify_one_way_account_mode(&self) -> anyhow::Result<()> {
        let text = self.signed_request(reqwest::Method::GET, "/futures/usdt/accounts", "", None).await?;
        ensure_single_position_mode(&text)
    }

    /// 单合约设逐仓 + 表观杠杆：先尝试 `POST /futures/usdt/positions/cross_mode` 切 `ISOLATED`（兼容新版统一/演进账户），
    /// 再执行 `POST /futures/usdt/positions/{contract}/leverage?leverage={leverage}`（经典账户直接凭 `leverage > 0` 切逐仓），
    /// 并校验返回持仓对象的最终保证金模式确实为 `Isolated`。
    pub(crate) async fn prepare_isolated_symbol(&self, symbol: &Symbol, leverage: u32) -> anyhow::Result<()> {
        if leverage == 0 {
            anyhow::bail!("gate futures leverage must be >= 1, got 0");
        }
        let contract = gate_contract(symbol);
        let cross_body = serde_json::json!({
            "contract": contract,
            "mode": "ISOLATED",
        });
        let cross_text = self
            .signed_request(reqwest::Method::POST, "/futures/usdt/positions/cross_mode", "", Some(cross_body))
            .await?;
        if let Ok(err) = serde_json::from_str::<GateErrorResponse>(&cross_text) {
            debug!(
                "gate futures cross_mode(ISOLATED) for {contract} returned {}: {} (continuing with leverage endpoint)",
                err.label, err.message
            );
        }

        let lev_path = format!("/futures/usdt/positions/{contract}/leverage");
        let lev_query = format!("leverage={leverage}");
        let lev_text = self.signed_request(reqwest::Method::POST, &lev_path, &lev_query, None).await?;
        verify_isolated_leverage_response(&lev_text, symbol)
    }

    /// `POST /futures/usdt/positions/{contract}/margin?change={amount_usdt}`：追补/减少逐仓保证金。
    pub(crate) async fn adjust_isolated_margin(&self, symbol: &Symbol, amount_usdt: Decimal) -> anyhow::Result<()> {
        if amount_usdt.is_zero() {
            anyhow::bail!("gate futures isolated margin adjustment amount must be non-zero");
        }
        let path = format!("/futures/usdt/positions/{}/margin", gate_contract(symbol));
        let query = format!("change={}", amount_usdt.normalize());
        let text = self.signed_request(reqwest::Method::POST, &path, &query, None).await?;
        if let Ok(err) = serde_json::from_str::<GateErrorResponse>(&text) {
            anyhow::bail!("gate futures error {}: {}", err.label, err.message);
        }
        Ok(())
    }
}

async fn signed_request(
    http: &reqwest::Client,
    api_key: &str,
    api_secret: &str,
    method: reqwest::Method,
    path: &str,
    query: &str,
    body: Option<serde_json::Value>,
) -> anyhow::Result<String> {
    let body_str = body.as_ref().map(|b| b.to_string()).unwrap_or_default();
    let timestamp = (now_ms() / 1000).to_string();
    let full_path = format!("{API_PREFIX}{path}");
    let signature = gate_sign(api_secret, method.as_str(), &full_path, query, &body_str, &timestamp);
    let url = if query.is_empty() { format!("{HOST}{full_path}") } else { format!("{HOST}{full_path}?{query}") };

    crate::ratelimit::throttle(HOST).await;
    let mut request = http
        .request(method, url)
        .header("KEY", api_key)
        .header("Timestamp", &timestamp)
        .header("SIGN", &signature);
    if body.is_some() {
        request = request.header("Content-Type", "application/json").body(body_str);
    }
    let resp = request.send().await.context("gate futures request failed")?;
    resp.text().await.context("failed to read gate futures response body")
}

#[async_trait]
impl OrderProvider for GateFuturesOrderProvider {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    /// `POST /futures/usdt/orders`，市价单 = `price: "0"` + `tif: "ioc"`。
    async fn place_market_order_raw(&self, req: &MarketOrderRequest) -> anyhow::Result<OrderResult> {
        let OrderAmount::Base(quantity) = req.amount else {
            anyhow::bail!("{} does not support quote-amount market orders", self.venue());
        };
        let contracts = self.contract_sizes.to_contracts(&req.symbol, quantity).await?;
        let body = build_market_order_body(&req.symbol, req.side, contracts, req.reduce_only, req.client_order_id.as_deref())
            .with_context(|| format!("{quantity} {} 换算成 {contracts} 张", req.symbol.base))?;
        let text = self.signed_request(reqwest::Method::POST, "/futures/usdt/orders", "", Some(body)).await?;
        self.contract_sizes.convert_result(&req.symbol, parse_order_response(&text)?).await
    }

    /// `POST /futures/usdt/orders`，限价 IOC 单 = 正常 `price` + `tif: "ioc"`。
    async fn place_limit_ioc_order_raw(&self, req: &LimitIocOrderRequest) -> anyhow::Result<OrderResult> {
        let contracts = self.contract_sizes.to_contracts(&req.symbol, req.quantity).await?;
        let body = build_limit_ioc_order_body(
            &req.symbol,
            req.side,
            contracts,
            req.price,
            req.reduce_only,
            req.client_order_id.as_deref(),
        )
        .with_context(|| format!("{} {} 换算成 {contracts} 张", req.quantity, req.symbol.base))?;
        let text = self.signed_request(reqwest::Method::POST, "/futures/usdt/orders", "", Some(body)).await?;
        self.contract_sizes.convert_result(&req.symbol, parse_order_response(&text)?).await
    }

    /// `POST /futures/usdt/orders`，限价单 = 正常 `price` + `tif: "gtc"`；
    /// `post_only` 时 `tif: "poc"`。数量换算同市价单，价格不用换。
    async fn place_limit_order_raw(&self, req: &LimitOrderRequest) -> anyhow::Result<OrderResult> {
        let contracts = self.contract_sizes.to_contracts(&req.symbol, req.quantity).await?;
        let body = build_limit_order_body(
            &req.symbol,
            req.side,
            contracts,
            req.price,
            req.post_only,
            req.reduce_only,
            req.client_order_id.as_deref(),
        )
        .with_context(|| format!("{} {} 换算成 {contracts} 张", req.quantity, req.symbol.base))?;
        let text = self.signed_request(reqwest::Method::POST, "/futures/usdt/orders", "", Some(body)).await?;
        self.contract_sizes.convert_result(&req.symbol, parse_order_response(&text)?).await
    }

    /// `DELETE /futures/usdt/orders/{id}`。成功时返回被撤订单，失败返回错误体，
    /// 只表示撤单指令被接受，终态仍以私有订单流为准。
    async fn cancel_order(&self, _symbol: &Symbol, exchange_order_id: &str) -> anyhow::Result<()> {
        let path = format!("/futures/usdt/orders/{exchange_order_id}");
        let text = self.signed_request(reqwest::Method::DELETE, &path, "", None).await?;
        parse_order_response(&text).map(|_| ())
    }

    /// `GET /futures/usdt/orders/{id}`，合约订单号全局唯一；symbol 只用来把张数换成币数。
    /// Gate 订单详情接口不带真实成交手续费，有成交时像 Binance 一样补查一次
    /// `GET /futures/usdt/my_trades` 汇总真实 USDT 手续费。
    async fn query_order(&self, symbol: &Symbol, exchange_order_id: &str) -> anyhow::Result<OrderResult> {
        let path = format!("/futures/usdt/orders/{exchange_order_id}");
        let text = self.signed_request(reqwest::Method::GET, &path, "", None).await?;
        let mut result = self.contract_sizes.convert_result(symbol, parse_order_response(&text)?).await?;

        if result.fee.is_none() && result.filled_qty > Decimal::ZERO {
            match self.query_order_fee(symbol, exchange_order_id).await {
                Ok((fee, fee_asset)) => {
                    result.fee = fee;
                    result.fee_asset = fee_asset;
                }
                Err(err) => {
                    warn!(
                        "gate futures query_order: 补查 my_trades 手续费失败(order_id={exchange_order_id})，手续费留空交给估算兜底: {err:#}"
                    );
                }
            }
        }

        Ok(result)
    }

    /// `GET /futures/usdt/positions/{contract}`：单向持仓模式下 `size` 是净持仓
    /// 张数(多正空负)，换成币数返回；双向持仓模式下这个接口报错，正好当作前置
    /// 条件检查。
    async fn perp_position(&self, symbol: &Symbol) -> anyhow::Result<Decimal> {
        let path = format!("/futures/usdt/positions/{}", gate_contract(symbol));
        let text = self.signed_request(reqwest::Method::GET, &path, "", None).await?;
        self.contract_sizes.from_contracts(symbol, parse_position(&text)?).await
    }
}

fn build_http_client(proxy: Option<&str>) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(10));
    if let Some(proxy) = proxy {
        let proxy = reqwest::Proxy::all(format!("http://{proxy}")).context("invalid proxy address")?;
        builder = builder.proxy(proxy);
    }
    builder.build().context("failed to build gate futures http client")
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// 和 `order::gate::gate_sign` 完全相同的算法(REST v4 HMAC-SHA512)。
fn gate_sign(secret: &str, method: &str, url_path: &str, query_string: &str, body: &str, timestamp: &str) -> String {
    let body_hash = hex_encode(ring::digest::digest(&ring::digest::SHA512, body.as_bytes()).as_ref());
    let payload = format!("{method}\n{url_path}\n{query_string}\n{body_hash}\n{timestamp}");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA512, secret.as_bytes());
    let signature = ring::hmac::sign(&key, payload.as_bytes());
    hex_encode(signature.as_ref())
}

fn gate_ws_auth(api_key: &str, api_secret: &str, channel: &str, event: &str, time_secs: u64) -> serde_json::Value {
    let sign_str = format!("channel={channel}&event={event}&time={time_secs}");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA512, api_secret.as_bytes());
    let signature = ring::hmac::sign(&key, sign_str.as_bytes());
    serde_json::json!({
        "method": "api_key",
        "KEY": api_key,
        "SIGN": hex_encode(signature.as_ref()),
    })
}

fn gate_contract(symbol: &Symbol) -> String {
    format!("{}_{}", symbol.base, symbol.quote).to_ascii_uppercase()
}

/// Gate `text` 自定义单号：必须以 `t-` 开头，前缀之后不超过 28 字节。超长时
/// 保留末尾(时间戳+随机数)截掉开头，规则同 `order::gate::gate_client_order_id`。
/// 推送回来时 [`parse_futures_order_update`] 会去掉 `t-` 前缀，所以只要内部
/// client_order_id 不超过 28 字节(如 `cross_funding` 自己生成的短 id)，就能按
/// client_order_id 原样关联回内部订单。
fn gate_client_order_id(client_order_id: Option<&str>) -> Option<String> {
    let id = client_order_id?;
    if id.is_empty() {
        return None;
    }
    let chars: Vec<char> = id.chars().collect();
    let truncated: String = if chars.len() > 28 { chars[chars.len() - 28..].iter().collect() } else { id.to_string() };
    Some(format!("{CLIENT_ID_PREFIX}{truncated}"))
}

/// `size` 必须是整数张，买正卖负。
fn build_market_order_body(
    symbol: &Symbol,
    side: OrderSide,
    quantity: Decimal,
    reduce_only: bool,
    client_order_id: Option<&str>,
) -> anyhow::Result<serde_json::Value> {
    if quantity.fract() != Decimal::ZERO {
        anyhow::bail!("gate futures order size must be whole contracts, got {quantity}");
    }
    let contracts = quantity.to_i64().with_context(|| format!("gate futures order size out of range: {quantity}"))?;
    let size = match side {
        OrderSide::Buy => contracts,
        OrderSide::Sell => -contracts,
    };
    let mut body = serde_json::json!({
        "contract": gate_contract(symbol),
        "size": size,
        "price": "0",
        "tif": "ioc",
    });
    if reduce_only {
        body["reduce_only"] = serde_json::Value::Bool(true);
    }
    if let Some(text) = gate_client_order_id(client_order_id) {
        body["text"] = serde_json::Value::String(text);
    }
    Ok(body)
}

fn build_limit_ioc_order_body(
    symbol: &Symbol,
    side: OrderSide,
    quantity: Decimal,
    price: Decimal,
    reduce_only: bool,
    client_order_id: Option<&str>,
) -> anyhow::Result<serde_json::Value> {
    if price <= Decimal::ZERO {
        anyhow::bail!("gate futures order price must be positive, got {price}");
    }
    let mut body = build_market_order_body(symbol, side, quantity, reduce_only, client_order_id)?;
    body["price"] = serde_json::Value::String(price.normalize().to_string());
    body["tif"] = serde_json::Value::String("ioc".to_string());
    Ok(body)
}

fn build_limit_order_body(
    symbol: &Symbol,
    side: OrderSide,
    quantity: Decimal,
    price: Decimal,
    post_only: bool,
    reduce_only: bool,
    client_order_id: Option<&str>,
) -> anyhow::Result<serde_json::Value> {
    if price <= Decimal::ZERO {
        anyhow::bail!("gate futures order price must be positive, got {price}");
    }
    let mut body = build_market_order_body(symbol, side, quantity, reduce_only, client_order_id)?;
    body["price"] = serde_json::Value::String(price.normalize().to_string());
    body["tif"] = serde_json::Value::String(if post_only { "poc" } else { "gtc" }.to_string());
    Ok(body)
}

#[derive(Debug, Deserialize)]
struct GateErrorResponse {
    label: String,
    /// 有的错误只带 `label`(如 `{"label":"POSITION_NOT_FOUND"}`)。
    #[serde(default)]
    message: String,
}

/// REST 和 WS 推送共用的合约订单字段。`id` 是整数，`size`/`left` 普通合约是
/// 整数、开了小数张的合约可能是字符串，`fill_price` REST 是字符串、WS 是数字——
/// `Decimal` 的默认反序列化都接受。
#[derive(Debug, Deserialize)]
struct FuturesOrder {
    id: serde_json::Value,
    #[serde(default)]
    contract: Option<String>,
    #[serde(default)]
    size: Decimal,
    #[serde(default)]
    left: Decimal,
    #[serde(default)]
    fill_price: Option<Decimal>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    finish_as: Option<String>,
    #[serde(default)]
    text: Option<String>,
    /// 只有 WS 推送带：订单累计手续费(USDT)，正数是扣费、负数是 maker 返佣。
    #[serde(default)]
    fee: Option<Decimal>,
    /// 只有 WS 推送带：点卡抵扣的累计手续费，暂不入账。
    #[serde(default)]
    point_fee: Option<Decimal>,
}

impl FuturesOrder {
    fn id_string(&self) -> String {
        match &self.id {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        }
    }

    /// 已成交张数(绝对值)。
    fn filled_qty(&self) -> Decimal {
        (self.size.abs() - self.left.abs()).max(Decimal::ZERO)
    }

    fn avg_price(&self) -> Option<Decimal> {
        self.fill_price.filter(|p| *p > Decimal::ZERO)
    }

    /// `finished` + `finish_as=filled` 才是全部成交；其它终态原因(`ioc` 剩余
    /// 部分被撤、`cancelled`、`liquidated`、`stp` 等)统一按 Expired，成交量如实
    /// 保留在 filled_qty 里，和 `order::gate` 的既有约定一致。
    fn status(&self) -> OrderStatus {
        let has_fill = self.filled_qty() > Decimal::ZERO;
        match self.status.as_deref() {
            Some("finished") => match self.finish_as.as_deref() {
                Some("filled") => OrderStatus::Filled,
                _ => OrderStatus::Expired,
            },
            _ if has_fill => OrderStatus::PartiallyFilled,
            _ => OrderStatus::New,
        }
    }

    /// 去掉 `t-` 前缀还原内部 client_order_id；不是 `t-` 开头的(如网页下单的
    /// `web`、`api`)不是我们下的单，不带 client_order_id，交给 exchange_order_id 兜底。
    fn client_order_id(&self) -> Option<String> {
        self.text
            .as_deref()
            .and_then(|t| t.strip_prefix(CLIENT_ID_PREFIX))
            .filter(|t| !t.is_empty())
            .map(str::to_string)
    }
}

/// 合约订单 REST 响应不带实际手续费(只有费率 `tkfr`/`mkfr`)，fee 留空交给
/// 估算兜底。
fn parse_order_response(text: &str) -> anyhow::Result<OrderResult> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let order: FuturesOrder =
        serde_json::from_str(text).with_context(|| format!("failed to parse gate futures order response, raw body: {text}"))?;
    Ok(OrderResult {
        order_id: order.id_string(),
        status: order.status(),
        filled_qty: order.filled_qty(),
        avg_price: order.avg_price(),
        fee: None,
        fee_asset: None,
    })
}

#[derive(Debug, Deserialize)]
struct MyFuturesTradeEntry {
    #[serde(default)]
    order_id: Option<serde_json::Value>,
    #[serde(default)]
    fee: Option<Decimal>,
    #[serde(default)]
    point_fee: Option<Decimal>,
}

impl MyFuturesTradeEntry {
    fn order_id_str(&self) -> Option<String> {
        self.order_id.as_ref().map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
    }
}

fn parse_my_trades_fee(text: &str, exchange_order_id: &str) -> anyhow::Result<(Option<Decimal>, Option<String>)> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let trades: Vec<MyFuturesTradeEntry> = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures my_trades response, raw body: {text}"))?;
    let mut total = Decimal::ZERO;
    let mut count = 0usize;
    for t in trades {
        if let Some(oid) = t.order_id_str()
            && !oid.is_empty()
            && oid != exchange_order_id
        {
            continue;
        }
        if let Some(pf) = t.point_fee.filter(|f| !f.is_zero()) {
            warn!("gate futures order {exchange_order_id} my_trades point_fee={pf}: 点卡抵扣的手续费暂不入账");
        }
        if let Some(fee) = t.fee {
            total += fee;
            count += 1;
        }
    }
    if count > 0 {
        Ok((Some(total), Some("USDT".to_string())))
    } else {
        Ok((None, None))
    }
}

#[derive(Debug, Deserialize)]
struct PositionResponse {
    size: Decimal,
}

/// 从没在该合约上开过仓时 Gate 返回 `POSITION_NOT_FOUND`，按 0 仓位处理。
fn parse_position(text: &str) -> anyhow::Result<Decimal> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        if err.label == "POSITION_NOT_FOUND" {
            return Ok(Decimal::ZERO);
        }
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let position: PositionResponse =
        serde_json::from_str(text).with_context(|| format!("failed to parse gate futures position response, raw body: {text}"))?;
    Ok(position.size)
}

/// `account_book` 的一条流水。`time` 是带小数的秒(数字)，`change` 是字符串。
#[derive(Debug, Deserialize)]
struct AccountBookEntry {
    time: serde_json::Value,
    change: String,
}

fn parse_funding_history(
    text: &str,
    symbol: &Symbol,
    start_time_ms: Option<u64>,
) -> anyhow::Result<Vec<FundingIncomeRecord>> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let entries: Vec<AccountBookEntry> = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures account_book response, raw body: {text}"))?;
    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        let secs: Decimal = match &entry.time {
            serde_json::Value::Number(n) => n.to_string().parse().ok(),
            serde_json::Value::String(s) => s.parse().ok(),
            _ => None,
        }
        .with_context(|| format!("invalid gate account_book time {:?}, raw body: {text}", entry.time))?;
        let time_ms = (secs * Decimal::from(1000)).trunc().to_u64().context("gate account_book time out of range")?;
        // `from` 只精确到秒，可能带回游标之前的记录，这里按毫秒再过滤一次。
        if start_time_ms.is_some_and(|start| time_ms < start) {
            continue;
        }
        let income: Decimal = entry
            .change
            .parse()
            .with_context(|| format!("invalid gate account_book change '{}'", entry.change))?;
        records.push(FundingIncomeRecord { symbol: symbol.clone(), income, time_ms, tran_id: time_ms as i64 });
    }
    records.sort_by_key(|r| r.tran_id);
    Ok(records)
}

#[derive(Debug, Deserialize)]
struct AccountResponse {
    user: serde_json::Value,
    #[serde(default)]
    total: Decimal,
    #[serde(default)]
    available: Decimal,
    #[serde(default)]
    unrealised_pnl: Decimal,
    #[serde(default)]
    in_dual_mode: bool,
}

fn ensure_single_position_mode(text: &str) -> anyhow::Result<()> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let acct: AccountResponse = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures account response, raw body: {text}"))?;
    if acct.in_dual_mode {
        anyhow::bail!("gate futures 账户是双向持仓模式(in_dual_mode=true)，需要先在交易所改成单向持仓");
    }
    Ok(())
}

fn parse_account_balance(text: &str) -> anyhow::Result<PerpAccountBalance> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let acct: AccountResponse = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures account response, raw body: {text}"))?;
    let wallet = acct.total;
    let upnl = acct.unrealised_pnl;
    Ok(PerpAccountBalance {
        wallet_balance_usdt: wallet.normalize(),
        unrealized_pnl_usdt: upnl.normalize(),
        total_equity_usdt: (wallet + upnl).normalize(),
        available_usdt: acct.available.normalize(),
    })
}

#[derive(Debug, Deserialize)]
struct GatePositionDetailEntry {
    #[serde(default)]
    contract: String,
    #[serde(default)]
    size: Decimal,
    #[serde(default)]
    leverage: Option<Decimal>,
    #[serde(default)]
    cross_leverage_limit: Option<Decimal>,
    #[serde(default)]
    pos_margin_mode: Option<String>,
    #[serde(default)]
    entry_price: Decimal,
    #[serde(default)]
    mark_price: Decimal,
    #[serde(default)]
    liq_price: Option<Decimal>,
    #[serde(default)]
    margin: Decimal,
    #[serde(default)]
    unrealised_pnl: Decimal,
    #[serde(default)]
    value: Option<Decimal>,
    #[serde(default)]
    maintenance_rate: Option<Decimal>,
    #[serde(default)]
    maintenance_margin: Option<Decimal>,
}

impl GatePositionDetailEntry {
    fn resolved_margin_mode(&self) -> MarginMode {
        if let Some(mode) = self.pos_margin_mode.as_deref() {
            if mode.eq_ignore_ascii_case("isolated") {
                return MarginMode::Isolated;
            }
            if mode.eq_ignore_ascii_case("cross") {
                return MarginMode::Cross;
            }
        }
        // 经典合约账户中 leverage > 0 表示逐仓，leverage == 0 表示全仓。
        if self.leverage.unwrap_or(Decimal::ZERO) > Decimal::ZERO {
            MarginMode::Isolated
        } else {
            MarginMode::Cross
        }
    }
}

fn verify_isolated_leverage_response(text: &str, symbol: &Symbol) -> anyhow::Result<()> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let entry: GatePositionDetailEntry = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures set leverage response, raw body: {text}"))?;
    if entry.resolved_margin_mode() != MarginMode::Isolated {
        anyhow::bail!("gate futures failed to set {symbol} into isolated margin mode (response: {text})");
    }
    Ok(())
}

fn parse_position_details_raw(text: &str) -> anyhow::Result<Vec<(PerpPositionDetail, Decimal)>> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let entries: Vec<GatePositionDetailEntry> = serde_json::from_str(text)
        .with_context(|| format!("failed to parse gate futures positions response, raw body: {text}"))?;
    let mut out = Vec::new();
    for e in entries {
        if e.size.is_zero() {
            continue;
        }
        let Some((base, quote)) = e.contract.split_once('_') else {
            continue;
        };
        if !quote.eq_ignore_ascii_case("USDT") || base.is_empty() {
            continue;
        }
        let margin_mode = e.resolved_margin_mode();
        let leverage = match margin_mode {
            MarginMode::Isolated => e.leverage.filter(|v| *v > Decimal::ZERO),
            MarginMode::Cross => e
                .leverage
                .filter(|v| *v > Decimal::ZERO)
                .or_else(|| e.cross_leverage_limit.filter(|v| *v > Decimal::ZERO)),
        };
        let maint_margin = e.maintenance_margin.filter(|v| *v > Decimal::ZERO).or_else(|| {
            match (e.value, e.maintenance_rate) {
                (Some(val), Some(rate)) if !val.is_zero() && rate > Decimal::ZERO => Some(val.abs() * rate),
                _ => None,
            }
        });
        let margin_equity = if margin_mode == MarginMode::Isolated || e.margin > Decimal::ZERO {
            Some(e.margin + e.unrealised_pnl)
        } else {
            None
        };
        let margin_ratio = match (maint_margin, margin_equity) {
            (Some(mm), Some(eq)) => {
                if mm <= Decimal::ZERO {
                    Some(Decimal::ZERO)
                } else if eq > Decimal::ZERO {
                    Some((mm / eq).round_dp(8))
                } else {
                    Some(Decimal::ONE)
                }
            }
            _ => None,
        };
        out.push((
            PerpPositionDetail {
                symbol: Symbol::new(base, "USDT"),
                net_qty: e.size,
                entry_price: e.entry_price.normalize(),
                mark_price: e.mark_price.normalize(),
                unrealized_pnl_usdt: e.unrealised_pnl.normalize(),
                margin_mode,
                leverage: leverage.map(|v| v.normalize()),
                isolated_margin_usdt: (margin_mode == MarginMode::Isolated).then(|| e.margin.normalize()),
                liquidation_price: e.liq_price.filter(|v| *v > Decimal::ZERO).map(|v| v.normalize()),
                margin_ratio,
            },
            e.size,
        ));
    }
    Ok(out)
}

fn parse_account_user_id(text: &str) -> anyhow::Result<String> {
    if let Ok(err) = serde_json::from_str::<GateErrorResponse>(text) {
        anyhow::bail!("gate futures error {}: {}", err.label, err.message);
    }
    let account: AccountResponse =
        serde_json::from_str(text).with_context(|| format!("failed to parse gate futures account response, raw body: {text}"))?;
    match account.user {
        serde_json::Value::String(s) if !s.is_empty() => Ok(s),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        other => anyhow::bail!("gate futures account response has invalid user id: {other}"),
    }
}

/// Gate.io USDT 本位永续私有订单流：订阅 `futures.orders`，payload 是
/// `[user_id, "!all"]`(全部合约)，所以启动时先用 `GET /futures/usdt/accounts`
/// 查出 user id。鉴权方式和现货 `spot.orders` 相同(内嵌在订阅请求的 `auth` 里)。
/// 推送里的数量单位是张，交给 `OrderManager` 之前用和下单网关同一份
/// [`ContractSizeCache`] 换成币数。
pub struct GateFuturesPrivateOrderStream {
    venue: Venue,
    api_key: String,
    api_secret: String,
    proxy: Option<String>,
    http: reqwest::Client,
    contract_sizes: Arc<ContractSizeCache>,
}

impl GateFuturesPrivateOrderStream {
    pub fn new(
        venue: Venue,
        api_key: String,
        api_secret: String,
        contract_sizes: Arc<ContractSizeCache>,
        proxy: Option<&str>,
    ) -> anyhow::Result<Self> {
        let http = build_http_client(proxy)?;
        Ok(Self { venue, api_key, api_secret, proxy: proxy.map(str::to_string), http, contract_sizes })
    }

    pub fn from_env(venue: Venue, contract_sizes: Arc<ContractSizeCache>, proxy: Option<&str>) -> anyhow::Result<Self> {
        let api_key = std::env::var("GATE_API_KEY").context("GATE_API_KEY not set")?;
        let api_secret = std::env::var("GATE_API_SECRET").context("GATE_API_SECRET not set")?;
        Self::new(venue, api_key, api_secret, contract_sizes, proxy)
    }

    async fn fetch_user_id(&self) -> anyhow::Result<String> {
        let text = signed_request(
            &self.http,
            &self.api_key,
            &self.api_secret,
            reqwest::Method::GET,
            "/futures/usdt/accounts",
            "",
            None,
        )
        .await?;
        parse_account_user_id(&text)
    }

    fn subscribe_message(&self, user_id: &str) -> serde_json::Value {
        let time_secs = now_ms() / 1000;
        let auth = gate_ws_auth(&self.api_key, &self.api_secret, "futures.orders", "subscribe", time_secs);
        serde_json::json!({
            "time": time_secs,
            "channel": "futures.orders",
            "event": "subscribe",
            "payload": [user_id, "!all"],
            "auth": auth,
        })
    }

    async fn connect(&self) -> anyhow::Result<WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>> {
        let tcp = connect_tcp(WS_HOST, WS_PORT, self.proxy.as_deref()).await?;
        let (ws, _) = tokio_tungstenite::client_async_tls(WS_URL, tcp)
            .await
            .context("gate futures private order stream handshake failed")?;
        Ok(ws)
    }
}

impl OrderStreamSource for GateFuturesPrivateOrderStream {
    fn venue(&self) -> Venue {
        self.venue.clone()
    }

    fn spawn(self: Box<Self>, order_manager: Arc<OrderManager>) -> crate::order_manager::stream::StreamHandle {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let join = tokio::spawn(async move {
            let mut backoff = MIN_BACKOFF;
            let mut ready_tx = Some(ready_tx);
            let mut user_id: Option<String> = None;
            let mut last_fee_by_order: HashMap<String, Decimal> = HashMap::new();

            loop {
                let uid = match &user_id {
                    Some(uid) => uid.clone(),
                    None => match self.fetch_user_id().await {
                        Ok(uid) => {
                            user_id = Some(uid.clone());
                            uid
                        }
                        Err(err) => {
                            warn!(
                                "gate futures user id query failed for venue={} err={err:#}, retrying in {:?}",
                                self.venue, backoff
                            );
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(MAX_BACKOFF);
                            continue;
                        }
                    },
                };

                let mut ws = match self.connect().await {
                    Ok(ws) => ws,
                    Err(err) => {
                        warn!(
                            "gate futures private order stream connect failed for venue={} err={err:#}, retrying in {:?}",
                            self.venue, backoff
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        continue;
                    }
                };

                if let Err(err) = ws.send(Message::Text(self.subscribe_message(&uid).to_string())).await {
                    warn!(
                        "gate futures private order stream subscribe failed for venue={} err={err}, retrying in {:?}",
                        self.venue, backoff
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }

                debug!("gate futures private order stream connected for venue={}", self.venue);
                backoff = MIN_BACKOFF;
                if let Some(ready_tx) = ready_tx.take() {
                    let _ = ready_tx.send(());
                }

                let mut ping = tokio::time::interval(WS_PING_INTERVAL);
                ping.tick().await;
                loop {
                    tokio::select! {
                        _ = ping.tick() => {
                            let msg = serde_json::json!({"time": now_ms() / 1000, "channel": "futures.ping"});
                            if let Err(err) = ws.send(Message::Text(msg.to_string())).await {
                                warn!("gate futures private order stream ping failed for venue={} err={err}", self.venue);
                                break;
                            }
                        }
                        msg = ws.next() => {
                            let msg = match msg {
                                Some(Ok(msg)) => msg,
                                Some(Err(err)) => {
                                    warn!("gate futures private order stream error for venue={} err={err}", self.venue);
                                    break;
                                }
                                None => break,
                            };
                            let Message::Text(text) = msg else {
                                continue;
                            };
                            for update in parse_futures_order_update(&text, &self.venue, &mut last_fee_by_order) {
                                let order_ref = format!("{:?}/{:?}", update.client_order_id, update.exchange_order_id);
                                match self.contract_sizes.convert_update(update).await {
                                    Ok(update) => order_manager.handle_exchange_update(update).await,
                                    Err(err) => error!(
                                        "gate futures order update {order_ref} for venue={} dropped: 张数无法换算成币数 ({err:#})；若是本系统的订单，仓位需要用 set-position 人工修正",
                                        self.venue
                                    ),
                                }
                            }
                        }
                    }
                }

                warn!(
                    "gate futures private order stream disconnected for venue={}, reconnecting in {:?}",
                    self.venue, backoff
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        });
        crate::order_manager::stream::StreamHandle { join, ready: ready_rx }
    }
}

#[derive(Debug, Deserialize)]
struct WsEnvelope {
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    error: Option<serde_json::Value>,
    #[serde(default)]
    result: serde_json::Value,
}

/// 解析一条 `futures.orders` 推送。订阅确认里带 `error` 时(如鉴权失败)打
/// warn，否则只处理 `event == "update"`。
///
/// 推送里的 `fee` 是订单累计手续费(已对照真实成交确认)，和 `order::gate` 现货
/// 一样用 `last_fee_by_order` 记"上次看到的累计 fee"，做差得到
/// `ExchangeOrderUpdate.fee` 要求的增量；订单进入终态后从 map 里移除。USDT 本位
/// 合约手续费固定是 USDT。`point_fee`(点卡抵扣)暂不入账，只打 warn。
fn parse_futures_order_update(
    text: &str,
    venue: &Venue,
    last_fee_by_order: &mut HashMap<String, Decimal>,
) -> Vec<ExchangeOrderUpdate> {
    let Ok(envelope) = serde_json::from_str::<WsEnvelope>(text) else {
        return Vec::new();
    };
    if envelope.channel.as_deref() != Some("futures.orders") {
        return Vec::new();
    }
    if let Some(error) = envelope.error.filter(|e| !e.is_null()) {
        warn!("gate futures.orders error for venue={venue}: {error}");
        return Vec::new();
    }
    if envelope.event.as_deref() != Some("update") {
        return Vec::new();
    }
    let orders: Vec<FuturesOrder> = match serde_json::from_value(envelope.result) {
        Ok(orders) => orders,
        Err(err) => {
            warn!("failed to parse gate futures.orders message: {err}");
            return Vec::new();
        }
    };

    let ts_ms = now_ms();
    orders
        .into_iter()
        .map(|order| {
            let symbol = order
                .contract
                .as_deref()
                .and_then(|c| c.split_once('_'))
                .map(|(base, quote)| Symbol::new(base, quote));
            let id = order.id_string();
            let status = order.status();
            if let Some(point_fee) = order.point_fee.filter(|f| !f.is_zero()) {
                warn!(
                    "gate futures order {id} ({:?}) point_fee={point_fee}: 点卡抵扣的手续费暂不入账",
                    order.contract
                );
            }
            let fee = order.fee.map(|cumulative_fee| {
                let previous_fee = last_fee_by_order.get(&id).copied().unwrap_or(Decimal::ZERO);
                cumulative_fee - previous_fee
            });
            if matches!(status, OrderStatus::Filled | OrderStatus::Expired | OrderStatus::Rejected) {
                last_fee_by_order.remove(&id);
            } else if let Some(cumulative_fee) = order.fee {
                last_fee_by_order.insert(id.clone(), cumulative_fee);
            }
            ExchangeOrderUpdate {
                venue: venue.clone(),
                symbol,
                client_order_id: order.client_order_id(),
                exchange_order_id: Some(id),
                status,
                filled_qty: order.filled_qty(),
                avg_price: order.avg_price(),
                fee,
                fee_asset: fee.map(|_| "USDT".to_string()),
                ts_ms,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    #[test]
    fn builds_market_order_body_with_signed_size_and_reduce_only() {
        let symbol = Symbol::new("PEPE", "USDT");
        let buy = build_market_order_body(&symbol, OrderSide::Buy, Decimal::from(3), false, Some("cf-1-abcde")).unwrap();
        assert_eq!(buy["contract"], "PEPE_USDT");
        assert_eq!(buy["size"], 3);
        assert_eq!(buy["price"], "0");
        assert_eq!(buy["tif"], "ioc");
        assert_eq!(buy["text"], "t-cf-1-abcde");
        assert!(buy.get("reduce_only").is_none());

        let sell = build_market_order_body(&symbol, OrderSide::Sell, Decimal::from(3), true, None).unwrap();
        assert_eq!(sell["size"], -3);
        assert_eq!(sell["reduce_only"], true);
        assert!(sell.get("text").is_none());
    }

    #[test]
    fn builds_limit_and_ioc_order_bodies_with_post_only_and_reduce_only() {
        let symbol = Symbol::new("PEPE", "USDT");
        let gtc = build_limit_order_body(&symbol, OrderSide::Buy, d("3"), d("0.0000120"), false, false, None).unwrap();
        assert_eq!(gtc["tif"], "gtc");
        assert_eq!(gtc["price"], "0.000012");
        assert_eq!(gtc["size"], 3);
        assert!(gtc.get("reduce_only").is_none());

        let poc = build_limit_order_body(&symbol, OrderSide::Sell, d("3"), d("1"), true, true, None).unwrap();
        assert_eq!(poc["tif"], "poc");
        assert_eq!(poc["size"], -3);
        assert_eq!(poc["reduce_only"], true);

        let ioc = build_limit_ioc_order_body(&symbol, OrderSide::Buy, d("5"), d("0.25"), true, Some("ioc1")).unwrap();
        assert_eq!(ioc["tif"], "ioc");
        assert_eq!(ioc["price"], "0.25");
        assert_eq!(ioc["size"], 5);
        assert_eq!(ioc["reduce_only"], true);

        assert!(build_limit_order_body(&symbol, OrderSide::Buy, d("3"), d("0"), false, false, None).is_err());
        assert!(build_limit_ioc_order_body(&symbol, OrderSide::Buy, d("3"), d("0"), false, None).is_err());
    }

    #[test]
    fn market_order_body_rejects_fractional_contracts() {
        let err = build_market_order_body(&Symbol::new("PEPE", "USDT"), OrderSide::Buy, "1.5".parse().unwrap(), false, None)
            .unwrap_err();
        assert!(err.to_string().contains("whole contracts"));
    }

    #[test]
    fn parses_my_trades_fee_summing_matching_order() {
        let text = r#"[
            {"id":1,"order_id":"15675394","contract":"PEPE_USDT","size":-2,"price":"0.000004","role":"taker","fee":"0.004","point_fee":"0"},
            {"id":2,"order_id":15675394,"contract":"PEPE_USDT","size":-1,"price":"0.000004","role":"taker","fee":"0.002","point_fee":"0"},
            {"id":3,"order_id":"99999999","contract":"PEPE_USDT","size":-1,"price":"0.000004","role":"taker","fee":"0.500","point_fee":"0"}
        ]"#;
        let (fee, asset) = parse_my_trades_fee(text, "15675394").unwrap();
        assert_eq!(fee, Some(d("0.006")));
        assert_eq!(asset.as_deref(), Some("USDT"));

        let (empty_fee, empty_asset) = parse_my_trades_fee("[]", "15675394").unwrap();
        assert_eq!(empty_fee, None);
        assert_eq!(empty_asset, None);
    }

    #[test]
    fn gate_client_order_id_truncates_from_front() {
        let long = "x".repeat(10) + &"y".repeat(28);
        assert_eq!(gate_client_order_id(Some(&long)).unwrap(), format!("t-{}", "y".repeat(28)));
        assert_eq!(gate_client_order_id(Some("")), None);
    }

    #[test]
    fn parses_filled_order_response() {
        let text = r#"{"id":15675394,"contract":"PEPE_USDT","size":-3,"left":0,"fill_price":"0.000004036","status":"finished","finish_as":"filled","text":"t-cf-1-abcde"}"#;
        let result = parse_order_response(text).unwrap();
        assert_eq!(result.order_id, "15675394");
        assert_eq!(result.status, OrderStatus::Filled);
        assert_eq!(result.filled_qty, Decimal::from(3));
        assert_eq!(result.avg_price, Some("0.000004036".parse().unwrap()));
        assert_eq!(result.fee, None);
    }

    #[test]
    fn parses_partially_filled_ioc_as_expired() {
        let text = r#"{"id":1,"contract":"PEPE_USDT","size":10,"left":4,"fill_price":"0.000004","status":"finished","finish_as":"ioc"}"#;
        let result = parse_order_response(text).unwrap();
        assert_eq!(result.status, OrderStatus::Expired);
        assert_eq!(result.filled_qty, Decimal::from(6));
    }

    #[test]
    fn parse_order_response_surfaces_error() {
        let err = parse_order_response(r#"{"label":"INSUFFICIENT_AVAILABLE","message":"balance not enough"}"#).unwrap_err();
        assert!(err.to_string().contains("INSUFFICIENT_AVAILABLE"));
    }

    #[test]
    fn parses_funding_history_sorted_and_filtered_by_start() {
        let text = r#"[
            {"time": 1700028800.123, "change": "0.5", "balance": "100", "type": "fund", "text": "", "contract": "BTC_USDT", "id": "9"},
            {"time": 1700000000, "change": "-1.25", "balance": "99", "type": "fund", "text": "", "contract": "BTC_USDT", "id": "3"}
        ]"#;
        let symbol = Symbol::new("BTC", "USDT");
        let records = parse_funding_history(text, &symbol, None).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].time_ms, 1_700_000_000_000);
        assert_eq!(records[0].income, Decimal::new(-125, 2));
        assert_eq!(records[1].time_ms, 1_700_028_800_123);
        assert_eq!(records[1].tran_id, 1_700_028_800_123);

        let records = parse_funding_history(text, &symbol, Some(1_700_000_000_001)).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].income, Decimal::new(5, 1));

        let err = parse_funding_history(r#"{"label":"INVALID_KEY","message":"bad key"}"#, &symbol, None).unwrap_err();
        assert!(err.to_string().contains("INVALID_KEY"));
    }

    #[test]
    fn parses_position_size() {
        assert_eq!(parse_position(r#"{"contract":"PEPE_USDT","size":-12,"mode":"single"}"#).unwrap(), Decimal::from(-12));
        assert_eq!(parse_position(r#"{"contract":"PEPE_USDT","size":0}"#).unwrap(), Decimal::ZERO);
        assert!(parse_position(r#"{"label":"POSITION_DUAL_MODE","message":"dual mode"}"#).is_err());
        assert_eq!(parse_position(r#"{"label":"POSITION_NOT_FOUND"}"#).unwrap(), Decimal::ZERO);
    }

    #[test]
    fn parses_account_user_id() {
        assert_eq!(parse_account_user_id(r#"{"user":1666,"currency":"USDT","total":"10"}"#).unwrap(), "1666");
        assert!(parse_account_user_id(r#"{"label":"INVALID_KEY","message":"bad key"}"#).is_err());
    }

    #[test]
    fn parses_futures_orders_update_stripping_text_prefix() {
        let venue = Venue::new("gate_futures");
        let text = r#"{
            "time": 1541505434,
            "channel": "futures.orders",
            "event": "update",
            "result": [
                {"id": 3369218, "contract": "PEPE_USDT", "size": 5, "left": 0, "fill_price": 0.000004036,
                 "status": "finished", "finish_as": "filled", "text": "t-cf-1700000000000-abcde", "user": "1666"},
                {"id": 3369219, "contract": "PEPE_USDT", "size": -5, "left": -2, "fill_price": 0.000004,
                 "status": "open", "finish_as": "_new", "text": "web"}
            ]
        }"#;
        let updates = parse_futures_order_update(text, &venue, &mut HashMap::new());
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[0].client_order_id.as_deref(), Some("cf-1700000000000-abcde"));
        assert_eq!(updates[0].exchange_order_id.as_deref(), Some("3369218"));
        assert_eq!(updates[0].status, OrderStatus::Filled);
        assert_eq!(updates[0].filled_qty, Decimal::from(5));
        assert_eq!(updates[0].symbol, Some(Symbol::new("PEPE", "USDT")));
        assert_eq!(updates[1].client_order_id, None);
        assert_eq!(updates[1].status, OrderStatus::PartiallyFilled);
        assert_eq!(updates[1].filled_qty, Decimal::from(3));
        assert_eq!(updates[0].fee, None);
        assert_eq!(updates[0].fee_asset, None);
    }

    #[test]
    fn futures_order_fee_is_cumulative_and_diffed_per_order() {
        let venue = Venue::new("gate_futures");
        let mut last_fee_by_order = HashMap::new();
        let push = |left: i64, status: &str, fee: &str| {
            format!(
                r#"{{"time":1,"channel":"futures.orders","event":"update","result":[
                    {{"id":449797012801531168,"contract":"AGPU_USDT","size":57,"left":{left},"fill_price":5.1,
                      "status":"{status}","finish_as":"filled","text":"t-cf-1","fee":{fee},"point_fee":0}}]}}"#
            )
        };

        let first = parse_futures_order_update(&push(54, "open", "0.00015418"), &venue, &mut last_fee_by_order);
        assert_eq!(first[0].fee, Some(d("0.00015418")));
        assert_eq!(first[0].fee_asset.as_deref(), Some("USDT"));
        assert_eq!(last_fee_by_order.get("449797012801531168"), Some(&d("0.00015418")));

        let second = parse_futures_order_update(&push(0, "finished", "0.02932418"), &venue, &mut last_fee_by_order);
        assert_eq!(second[0].status, OrderStatus::Filled);
        assert_eq!(second[0].fee, Some(d("0.02917")));
        assert!(last_fee_by_order.is_empty());

        // maker 返佣是负数，原样保留。
        let rebate = parse_futures_order_update(&push(0, "finished", "-0.0001"), &venue, &mut last_fee_by_order);
        assert_eq!(rebate[0].fee, Some(d("-0.0001")));
    }

    #[test]
    fn ignores_subscribe_ack_pong_and_other_channels() {
        let venue = Venue::new("gate_futures");
        let mut fees = HashMap::new();
        assert!(parse_futures_order_update(
            r#"{"time":1,"channel":"futures.orders","event":"subscribe","error":null,"result":{"status":"success"}}"#,
            &venue,
            &mut fees
        )
        .is_empty());
        assert!(parse_futures_order_update(
            r#"{"time":1,"channel":"futures.orders","event":"subscribe","error":{"code":2,"message":"invalid key"},"result":null}"#,
            &venue,
            &mut fees
        )
        .is_empty());
        assert!(parse_futures_order_update(
            r#"{"time":1,"channel":"futures.pong","event":"","result":null}"#,
            &venue,
            &mut fees
        )
        .is_empty());
        assert!(parse_futures_order_update("not json", &venue, &mut fees).is_empty());
    }

    #[test]
    fn subscribe_message_uses_user_id_and_all_contracts() {
        let contract_sizes =
            Arc::new(ContractSizeCache::new(Arc::new(crate::order::contract_size::tests::FakeSpecs::new(&[]))));
        let stream =
            GateFuturesPrivateOrderStream::new(Venue::new("gate_futures"), "k".into(), "s".into(), contract_sizes, None)
                .unwrap();
        let msg = stream.subscribe_message("1666");
        assert_eq!(msg["channel"], "futures.orders");
        assert_eq!(msg["payload"], serde_json::json!(["1666", "!all"]));
        assert_eq!(msg["auth"]["method"], "api_key");
    }

    #[test]
    fn parses_gate_account_balance_mode_and_position_details() {
        let acct_ok = r#"{
            "user": 1666,
            "currency": "USDT",
            "total": "1000.5",
            "unrealised_pnl": "-15.25",
            "available": "850.5",
            "in_dual_mode": false
        }"#;
        ensure_single_position_mode(acct_ok).unwrap();
        let bal = parse_account_balance(acct_ok).unwrap();
        assert_eq!(bal.wallet_balance_usdt, d("1000.5"));
        assert_eq!(bal.unrealized_pnl_usdt, d("-15.25"));
        assert_eq!(bal.total_equity_usdt, d("985.25"));
        assert_eq!(bal.available_usdt, d("850.5"));

        let acct_dual = r#"{"user": 1666, "total": "100", "available": "100", "unrealised_pnl": "0", "in_dual_mode": true}"#;
        assert!(ensure_single_position_mode(acct_dual).unwrap_err().to_string().contains("in_dual_mode"));

        let positions_json = r#"[
            {
                "contract": "PEPE_USDT",
                "size": -25,
                "leverage": "2",
                "pos_margin_mode": "isolated",
                "value": "200",
                "margin": "100",
                "entry_price": "0.008",
                "mark_price": "0.0088",
                "liq_price": "0.0155",
                "unrealised_pnl": "-20",
                "maintenance_rate": "0.01"
            },
            {
                "contract": "BTC_USDT",
                "size": 0,
                "leverage": "0",
                "entry_price": "0",
                "mark_price": "65000",
                "margin": "0",
                "unrealised_pnl": "0"
            }
        ]"#;
        let list = parse_position_details_raw(positions_json).unwrap();
        assert_eq!(list.len(), 1);
        let (p, contracts) = &list[0];
        assert_eq!(p.symbol, Symbol::new("PEPE", "USDT"));
        assert_eq!(*contracts, Decimal::from(-25));
        assert_eq!(p.margin_mode, MarginMode::Isolated);
        assert_eq!(p.leverage, Some(Decimal::TWO));
        assert_eq!(p.isolated_margin_usdt, Some(Decimal::from(100)));
        assert_eq!(p.liquidation_price, Some(d("0.0155")));
        // mm = 200 * 0.01 = 2.0, equity = 100 - 20 = 80.0 -> ratio = 2 / 80 = 0.025
        assert_eq!(p.margin_ratio, Some(d("0.025")));

        verify_isolated_leverage_response(
            r#"{"contract":"PEPE_USDT","size":0,"leverage":"2","pos_margin_mode":"isolated"}"#,
            &Symbol::new("PEPE", "USDT"),
        )
        .unwrap();
        assert!(verify_isolated_leverage_response(
            r#"{"contract":"PEPE_USDT","size":0,"leverage":"0","pos_margin_mode":"cross"}"#,
            &Symbol::new("PEPE", "USDT"),
        )
        .is_err());
    }
}
