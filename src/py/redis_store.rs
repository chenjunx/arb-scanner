//! 策略私有域 Redis 存储封装（`StrategyRedisStore`）。
//!
//! 架构隔离硬约束：
//! - 强制校验 `namespace` 必须以 `"arb_scanner:strategy:"` 开头；
//! - 所有读写方法只接受相对 `subkey`，内部统一拼接为 `"{namespace}:{subkey}"`；
//! - 物理杜绝策略层误读写底座核心 Key（`arb_scanner:orders`、`arb_scanner:positions`、
//!   `arb_scanner:funding_cursor` 等）。

use std::collections::HashMap;
use std::sync::Mutex;

use anyhow::Context;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use redis::Commands;

use crate::cli::wiring;

use super::anyhow_to_pyerr;

pub const REQUIRED_STRATEGY_PREFIX: &str = "arb_scanner:strategy:";

pub(crate) fn validate_strategy_namespace(raw: &str) -> PyResult<String> {
    let trimmed = raw.trim().trim_end_matches(':');
    if !trimmed.starts_with(REQUIRED_STRATEGY_PREFIX) {
        return Err(PyValueError::new_err(format!(
            "strategy redis namespace must start with '{REQUIRED_STRATEGY_PREFIX}' to stay isolated from engine keys, got '{raw}'"
        )));
    }
    let suffix = &trimmed[REQUIRED_STRATEGY_PREFIX.len()..];
    if suffix.is_empty() {
        return Err(PyValueError::new_err(
            "strategy redis namespace must include strategy_id after 'arb_scanner:strategy:'",
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_subkey(subkey: &str) -> PyResult<&str> {
    let s = subkey.trim().trim_matches(':');
    if s.is_empty() {
        return Err(PyValueError::new_err("subkey must not be empty"));
    }
    Ok(s)
}

#[pyclass(name = "StrategyRedisStore")]
pub struct PyStrategyRedisStore {
    namespace: String,
    redis_url: String,
    client: redis::Client,
    conn: Mutex<redis::Connection>,
}

impl PyStrategyRedisStore {
    fn full_key(&self, subkey: &str) -> PyResult<String> {
        let clean = validate_subkey(subkey)?;
        Ok(format!("{}:{clean}", self.namespace))
    }

    /// 执行一次 Redis 命令；若长连接因空闲断开产生 IO 错误，自动重连重试一次。
    fn with_conn<T, F>(&self, mut op: F) -> PyResult<T>
    where
        F: FnMut(&mut redis::Connection) -> redis::RedisResult<T>,
    {
        let mut guard = self.conn.lock().unwrap();
        match op(&mut guard) {
            Ok(val) => Ok(val),
            Err(err) if err.is_io_error() => {
                let mut fresh = self
                    .client
                    .get_connection()
                    .with_context(|| format!("failed to reconnect to redis at {}", self.redis_url))
                    .map_err(anyhow_to_pyerr)?;
                let res = op(&mut fresh).map_err(|e| PyRuntimeError::new_err(format!("redis error: {e}")))?;
                *guard = fresh;
                Ok(res)
            }
            Err(err) => Err(PyRuntimeError::new_err(format!("redis error: {err}"))),
        }
    }
}

#[pymethods]
impl PyStrategyRedisStore {
    #[new]
    #[pyo3(signature = (namespace, redis_url = None))]
    fn new(namespace: &str, redis_url: Option<&str>) -> PyResult<Self> {
        let ns = validate_strategy_namespace(namespace)?;
        let url = redis_url.map(str::to_string).unwrap_or_else(wiring::redis_url);
        let client = redis::Client::open(url.as_str())
            .with_context(|| format!("invalid redis url: {url}"))
            .map_err(anyhow_to_pyerr)?;
        let conn = client
            .get_connection()
            .with_context(|| format!("failed to connect to redis at {url}"))
            .map_err(anyhow_to_pyerr)?;
        Ok(Self {
            namespace: ns,
            redis_url: url,
            client,
            conn: Mutex::new(conn),
        })
    }

    #[getter]
    fn namespace(&self) -> &str {
        &self.namespace
    }

    #[getter]
    fn redis_url(&self) -> &str {
        &self.redis_url
    }

    fn full_key_for(&self, subkey: &str) -> PyResult<String> {
        self.full_key(subkey)
    }

    fn ping(&self) -> PyResult<bool> {
        let pong: String = self.with_conn(|c| redis::cmd("PING").query(c))?;
        Ok(pong.eq_ignore_ascii_case("PONG"))
    }

    fn get(&self, subkey: &str) -> PyResult<Option<String>> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.get(&key))
    }

    fn set(&self, subkey: &str, value: &str) -> PyResult<()> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.set(&key, value))
    }

    fn delete(&self, subkey: &str) -> PyResult<u64> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.del(&key))
    }

    fn hget(&self, subkey: &str, field: &str) -> PyResult<Option<String>> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.hget(&key, field))
    }

    fn hset(&self, subkey: &str, field: &str, value: &str) -> PyResult<()> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.hset(&key, field, value))
    }

    fn hdel(&self, subkey: &str, field: &str) -> PyResult<u64> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.hdel(&key, field))
    }

    fn hgetall(&self, subkey: &str) -> PyResult<HashMap<String, String>> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.hgetall(&key))
    }

    fn sadd(&self, subkey: &str, member: &str) -> PyResult<u64> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.sadd(&key, member))
    }

    fn srem(&self, subkey: &str, member: &str) -> PyResult<u64> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.srem(&key, member))
    }

    fn smembers(&self, subkey: &str) -> PyResult<Vec<String>> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.smembers(&key))
    }

    fn rpush(&self, subkey: &str, value: &str) -> PyResult<u64> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.rpush(&key, value))
    }

    #[pyo3(signature = (subkey, start = 0, stop = -1))]
    fn lrange(&self, subkey: &str, start: isize, stop: isize) -> PyResult<Vec<String>> {
        let key = self.full_key(subkey)?;
        self.with_conn(|c| c.lrange(&key, start, stop))
    }

    fn __repr__(&self) -> String {
        format!(
            "StrategyRedisStore(namespace='{}', redis_url='{}')",
            self.namespace, self.redis_url
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_guard_rejects_engine_prefixes() {
        assert!(validate_strategy_namespace("arb_scanner:orders").is_err());
        assert!(validate_strategy_namespace("arb_scanner:positions").is_err());
        assert!(validate_strategy_namespace("arb_scanner:strategy:").is_err());
        assert_eq!(
            validate_strategy_namespace("arb_scanner:strategy:v2c:shadow:").unwrap(),
            "arb_scanner:strategy:v2c:shadow"
        );
    }
}
