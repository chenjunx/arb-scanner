use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::net;
use crate::report::channel::ReportChannel;
use crate::report::types::{Report, ReportSectionOutput};

const DEFAULT_TELEGRAM_API_BASE: &str = "https://api.telegram.org";
const TELEGRAM_MAX_CHARS: usize = 3900;
const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 10;

/// Telegram Bot API 异步推送渠道（同时服务 `ReportTracker` 定期报告与即时事件通知）。
///
/// 环境变量约定：
/// - `TELEGRAM_BOT_TOKEN`（兼容别名 `TG_BOT_TOKEN`）
/// - `TELEGRAM_CHAT_ID`（兼容别名 `TG_CHAT_ID`）
/// - `TELEGRAM_MESSAGE_THREAD_ID`（可选，超级群 Topic ID）
pub struct TelegramChannel {
    http: reqwest::Client,
    api_base_url: String,
    bot_token: String,
    chat_id: String,
    message_thread_id: Option<i64>,
    max_retries: usize,
    retry_backoff: Duration,
}

#[derive(Serialize)]
struct SendMessagePayload<'a> {
    chat_id: &'a str,
    text: &'a str,
    disable_web_page_preview: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_thread_id: Option<i64>,
}

#[derive(Deserialize)]
struct TelegramApiResponse {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    parameters: Option<TelegramResponseParameters>,
}

#[derive(Deserialize)]
struct TelegramResponseParameters {
    #[serde(default)]
    retry_after: Option<f64>,
}

impl TelegramChannel {
    pub fn new(
        bot_token: impl Into<String>,
        chat_id: impl Into<String>,
        message_thread_id: Option<i64>,
        proxy: Option<&str>,
    ) -> anyhow::Result<Self> {
        let bot_token = bot_token.into().trim().to_string();
        let chat_id = chat_id.into().trim().to_string();
        if bot_token.is_empty() || chat_id.is_empty() {
            anyhow::bail!("Telegram bot_token and chat_id must not be empty");
        }
        let http = build_telegram_http_client(proxy)?;
        Ok(Self {
            http,
            api_base_url: DEFAULT_TELEGRAM_API_BASE.to_string(),
            bot_token,
            chat_id,
            message_thread_id,
            max_retries: 2,
            retry_backoff: Duration::from_millis(500),
        })
    }

    /// 从环境变量构造 `TelegramChannel`；未配置凭证时返回 `Ok(None)`（优雅降级为仅 `LogChannel`）。
    pub fn from_env(proxy: Option<&str>) -> anyhow::Result<Option<Self>> {
        let token = first_non_empty_env(&["TELEGRAM_BOT_TOKEN", "TG_BOT_TOKEN"]);
        let chat_id = first_non_empty_env(&["TELEGRAM_CHAT_ID", "TG_CHAT_ID"]);
        let (Some(token), Some(chat_id)) = (token, chat_id) else {
            return Ok(None);
        };
        let thread_id = first_non_empty_env(&["TELEGRAM_MESSAGE_THREAD_ID"])
            .and_then(|raw| raw.parse::<i64>().ok());

        let env_proxy = net::proxy_from_env();
        let effective_proxy = proxy.filter(|s| !s.trim().is_empty()).or(env_proxy.as_deref());
        Self::new(token, chat_id, thread_id, effective_proxy).map(Some)
    }

    pub fn with_api_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.api_base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    pub fn with_retry_policy(mut self, max_retries: usize, retry_backoff: Duration) -> Self {
        self.max_retries = max_retries;
        self.retry_backoff = retry_backoff;
        self
    }

    /// 脱敏展示目标会话标识（绝不暴露 `bot_token`）。
    pub fn masked_target(&self) -> String {
        let chars: Vec<char> = self.chat_id.chars().collect();
        let masked_cid = if chars.len() <= 4 {
            self.chat_id.clone()
        } else {
            let prefix: String = chars[..3].iter().collect();
            let suffix: String = chars[chars.len() - 3..].iter().collect();
            format!("{prefix}***{suffix}")
        };
        match self.message_thread_id {
            Some(tid) => format!("chat={masked_cid} (topic={tid})"),
            None => format!("chat={masked_cid}"),
        }
    }

    /// 发送任意长文本：自动按 UTF-8 字符数与换行边界切分，处理 429/5xx 退避重试，并对报错脱敏。
    pub async fn send_text(&self, text: &str) -> anyhow::Result<()> {
        let chunks = split_telegram_text(text, TELEGRAM_MAX_CHARS);
        if chunks.is_empty() {
            return Ok(());
        }
        let url = format!("{}/bot{}/sendMessage", self.api_base_url, self.bot_token);
        for chunk in &chunks {
            let payload = SendMessagePayload {
                chat_id: &self.chat_id,
                text: chunk,
                disable_web_page_preview: true,
                message_thread_id: self.message_thread_id,
            };
            self.post_chunk_with_retry(&url, &payload).await?;
        }
        Ok(())
    }

    async fn post_chunk_with_retry(
        &self,
        url: &str,
        payload: &SendMessagePayload<'_>,
    ) -> anyhow::Result<()> {
        let mut last_err = String::from("unknown telegram error");

        for attempt in 0..=self.max_retries {
            let send_res = self.http.post(url).json(payload).send().await;
            let resp = match send_res {
                Ok(r) => r,
                Err(err) => {
                    // `reqwest::Error` 默认格式会携带完整请求 URL（内含 bot_token），必须严格脱敏
                    last_err = sanitize_secret(&err.without_url().to_string(), &self.bot_token);
                    if attempt < self.max_retries {
                        tokio::time::sleep(self.backoff_for(attempt)).await;
                        continue;
                    }
                    anyhow::bail!("telegram request failed: {last_err}");
                }
            };

            let status = resp.status();
            let body_text = net::read_http_text(resp).await.unwrap_or_default();

            if status.is_success() {
                if let Ok(parsed) = serde_json::from_str::<TelegramApiResponse>(&body_text)
                    && !parsed.ok
                {
                    let desc = sanitize_secret(
                        parsed.description.as_deref().unwrap_or(&body_text),
                        &self.bot_token,
                    );
                    anyhow::bail!("telegram api rejected: {desc}");
                }
                return Ok(());
            }

            let parsed_err = serde_json::from_str::<TelegramApiResponse>(&body_text).ok();
            let safe_body = sanitize_secret(&truncate_chars(&body_text, 240), &self.bot_token);
            last_err = format!("HTTP {}: {}", status.as_u16(), safe_body.trim());

            if status.as_u16() == 429 && attempt < self.max_retries {
                let wait = parsed_err
                    .and_then(|p| p.parameters)
                    .and_then(|p| p.retry_after)
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .map(|secs| Duration::from_secs_f64(secs.clamp(0.1, 5.0)))
                    .unwrap_or_else(|| self.backoff_for(attempt));
                tokio::time::sleep(wait).await;
                continue;
            }

            if status.is_server_error() && attempt < self.max_retries {
                tokio::time::sleep(self.backoff_for(attempt)).await;
                continue;
            }

            anyhow::bail!("telegram sendMessage failed ({last_err})");
        }

        anyhow::bail!("telegram sendMessage failed ({last_err})")
    }

    fn backoff_for(&self, attempt: usize) -> Duration {
        let factor = 1u32.checked_shl(attempt as u32).unwrap_or(8);
        self.retry_backoff.saturating_mul(factor)
    }
}

#[async_trait]
impl ReportChannel for TelegramChannel {
    async fn send(&self, report: &Report) -> anyhow::Result<()> {
        if report.sections.is_empty() {
            return Ok(());
        }
        let mut lines = Vec::with_capacity(report.sections.len() * 2 + 1);
        lines.push(format!("📋 [定期报告] ts_ms={}", report.generated_at_ms));
        for sec in &report.sections {
            lines.push(format!("-- {} --\n{}", sec.title, sec.body));
        }
        self.send_text(&lines.join("\n")).await
    }

    async fn send_notification(
        &self,
        _source_id: &str,
        _at_ms: u64,
        section: &ReportSectionOutput,
    ) -> anyhow::Result<()> {
        let title = section.title.trim();
        let body = section.body.trim();
        let composed = if title.is_empty() || body.starts_with(title) {
            body.to_string()
        } else if body.is_empty() {
            title.to_string()
        } else {
            format!("{title}\n{body}")
        };
        self.send_text(&composed).await
    }
}

fn first_non_empty_env(keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn normalize_proxy_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

fn build_telegram_http_client(proxy: Option<&str>) -> anyhow::Result<reqwest::Client> {
    let mut builder =
        reqwest::Client::builder().timeout(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS));
    if let Some(raw_proxy) = proxy.map(str::trim).filter(|s| !s.is_empty()) {
        let proxy_url = normalize_proxy_url(raw_proxy);
        let req_proxy = reqwest::Proxy::all(&proxy_url)
            .with_context(|| format!("invalid telegram proxy address '{proxy_url}'"))?;
        builder = builder.proxy(req_proxy);
    }
    builder.build().context("failed to build telegram http client")
}

fn sanitize_secret(input: &str, secret: &str) -> String {
    if secret.is_empty() {
        input.to_string()
    } else {
        input.replace(secret, "<REDACTED_TOKEN>")
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in s.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

/// 按 UTF-8 字符数（而非字节下标）与换行边界安全切分超长消息，防止中文/Emoji 截断 panic 或触发 Telegram 4096 上限。
pub fn split_telegram_text(text: &str, max_chars: usize) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || max_chars == 0 {
        return Vec::new();
    }
    if trimmed.chars().count() <= max_chars {
        return vec![trimmed.to_string()];
    }

    let mut chunks: Vec<String> = Vec::new();
    let mut current_lines: Vec<String> = Vec::new();
    let mut current_chars = 0usize;

    for raw_line in trimmed.lines() {
        let mut remaining: Vec<char> = raw_line.chars().collect();
        while remaining.len() > max_chars {
            if !current_lines.is_empty() {
                chunks.push(current_lines.join("\n"));
                current_lines.clear();
                current_chars = 0;
            }
            let head: String = remaining[..max_chars].iter().collect();
            chunks.push(head);
            remaining.drain(..max_chars);
        }

        let line_str: String = remaining.iter().collect();
        let line_chars = remaining.len();
        let added = line_chars + usize::from(!current_lines.is_empty());
        if !current_lines.is_empty() && current_chars + added > max_chars {
            chunks.push(current_lines.join("\n"));
            current_lines.clear();
            current_lines.push(line_str);
            current_chars = line_chars;
        } else {
            current_lines.push(line_str);
            current_chars += added;
        }
    }

    if !current_lines.is_empty() {
        chunks.push(current_lines.join("\n"));
    }

    if chunks.len() <= 1 {
        return chunks;
    }
    let total = chunks.len();
    chunks
        .into_iter()
        .enumerate()
        .map(|(idx, body)| format!("[{}/{total}]\n{body}", idx + 1))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn split_utf8_chinese_and_emoji_safely() {
        let mut lines = Vec::new();
        for i in 0..40 {
            lines.push(format!("📊 第{i:02}行：跨所套利三维归因净盈亏 +$12.3456 USDT ✅"));
        }
        let full = lines.join("\n");
        let chunks = split_telegram_text(&full, 300);
        assert!(chunks.len() >= 4);
        assert!(chunks[0].starts_with("[1/"));
        for c in &chunks {
            assert!(c.chars().count() <= 320);
        }
    }

    #[tokio::test]
    async fn retries_429_and_502_then_delivers_payload() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured_bodies: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_clone = captured_bodies.clone();

        let server = tokio::spawn(async move {
            for attempt in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let req_str = String::from_utf8_lossy(&buf[..n]);
                if let Some((_, body_part)) = req_str.split_once("\r\n\r\n")
                    && let Ok(val) = serde_json::from_str::<serde_json::Value>(body_part)
                {
                    captured_clone.lock().unwrap().push(val);
                }

                let (status_line, resp_body) = match attempt {
                    0 => (
                        "HTTP/1.1 429 Too Many Requests",
                        r#"{"ok":false,"parameters":{"retry_after":0.02}}"#,
                    ),
                    1 => ("HTTP/1.1 502 Bad Gateway", "Bad Gateway"),
                    _ => ("HTTP/1.1 200 OK", r#"{"ok":true,"result":{"message_id":7}}"#),
                };
                let resp = format!(
                    "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let tg = TelegramChannel::new("123456:SECRET_XYZ", "-100998877", Some(9), None)
            .unwrap()
            .with_api_base_url(format!("http://{addr}"))
            .with_retry_policy(2, Duration::from_millis(10));

        let section = ReportSectionOutput {
            title: "🟢 [Shadow 启动]".to_string(),
            body: "槽位 1/5".to_string(),
        };
        tg.send_notification("shadow", 1000, &section).await.unwrap();
        server.await.unwrap();

        let bodies = captured_bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert_eq!(bodies[2]["chat_id"], "-100998877");
        assert_eq!(bodies[2]["message_thread_id"], 9);
        assert_eq!(bodies[2]["text"], "🟢 [Shadow 启动]\n槽位 1/5");
    }

    #[tokio::test]
    async fn redacts_bot_token_from_error_messages() {
        let secret = "777888:TOP_SECRET_TOKEN_VALUE";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let secret_echo = secret.to_string();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let body = format!(r#"{{"ok":false,"description":"unauthorized token {secret_echo}"}}"#);
            let resp = format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });

        let tg = TelegramChannel::new(secret, "12345", None, None)
            .unwrap()
            .with_api_base_url(format!("http://{addr}"))
            .with_retry_policy(0, Duration::from_millis(5));

        let err = tg.send_text("hello").await.unwrap_err().to_string();
        server.await.unwrap();
        assert!(!err.contains(secret), "token leaked in error: {err}");
        assert!(err.contains("<REDACTED_TOKEN>"));
    }
}
