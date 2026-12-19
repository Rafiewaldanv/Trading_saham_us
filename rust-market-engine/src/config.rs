use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs;
use std::path::Path;

use crate::engine::fibonacci::FiboSource;

fn default_webhook_max_retries() -> usize {
    3
}

fn default_webhook_timeout_ms() -> u64 {
    3000
}

fn default_fallback_jsonl_path() -> String {
    "signals_fallback.jsonl".to_string()
}

fn default_subgrade_jsonl_path() -> String {
    "signals_subgrade.jsonl".to_string()
}

fn default_binance_rest_base_url() -> String {
    "https://data-api.binance.vision".to_string()
}

fn default_binance_ws_base_url() -> String {
    "wss://data-stream.binance.vision:443".to_string()
}

fn default_alpaca_api_key_env() -> String {
    "APCA_API_KEY_ID".to_string()
}

fn default_alpaca_api_secret_env() -> String {
    "APCA_API_SECRET_KEY".to_string()
}

fn default_alpaca_rest_base_url() -> String {
    "https://data.alpaca.markets".to_string()
}

fn default_alpaca_ws_url() -> String {
    "wss://stream.data.alpaca.markets/v2/iex".to_string()
}

fn default_alpaca_feed() -> String {
    "iex".to_string()
}

fn default_opening_bell_hold_mins() -> u64 {
    15
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub watchlist: Vec<String>,
    pub ma_fast: usize,
    pub ma_mid: usize,
    pub ma_slow: usize,
    pub fibo_minor_period: usize,
    pub fibo_major_period: usize,
    pub fibo_source: FiboSource,
    pub volume_spike_threshold: f64,
    pub volume_sma_period: usize,
    pub rsi_period: usize,
    pub rsi_overbought: f64,
    pub daily_window_size: usize,
    pub intraday_window_size: usize,
    pub cooldown_secs: u64,
    pub min_confluence_score: u8,
    pub webhook_url: String,
    pub hmac_secret_env: String,
    pub hmac_default_secret: String,
    #[serde(default = "default_webhook_max_retries")]
    pub webhook_max_retries: usize,
    #[serde(default = "default_webhook_timeout_ms")]
    pub webhook_timeout_ms: u64,
    #[serde(default = "default_fallback_jsonl_path")]
    pub fallback_jsonl_path: String,
    #[serde(default = "default_subgrade_jsonl_path")]
    pub subgrade_jsonl_path: String,
    #[serde(default = "default_binance_rest_base_url")]
    pub binance_rest_base_url: String,
    #[serde(default = "default_binance_ws_base_url")]
    pub binance_ws_base_url: String,
    #[serde(default = "default_alpaca_api_key_env")]
    pub alpaca_api_key_env: String,
    #[serde(default = "default_alpaca_api_secret_env")]
    pub alpaca_api_secret_env: String,
    #[serde(default = "default_alpaca_rest_base_url")]
    pub alpaca_rest_base_url: String,
    #[serde(default = "default_alpaca_ws_url")]
    pub alpaca_ws_url: String,
    #[serde(default = "default_alpaca_feed")]
    pub alpaca_feed: String,
    #[serde(default = "default_opening_bell_hold_mins")]
    pub opening_bell_hold_mins: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    IoError(String),
    ParseError(String),
    ValidationError(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::IoError(msg) => write!(f, "Gagal membaca file konfigurasi: {}", msg),
            ConfigError::ParseError(msg) => write!(f, "Gagal parsing TOML: {}", msg),
            ConfigError::ValidationError(msg) => write!(f, "Konfigurasi tidak valid: {}", msg),
        }
    }
}

impl std::error::Error for ConfigError {}

impl Default for Config {
    fn default() -> Self {
        Self {
            watchlist: vec![
                "BTCUSDT".to_string(),
                "ETHUSDT".to_string(),
                "SOLUSDT".to_string(),
                "NVDA".to_string(),
                "AAPL".to_string(),
                "TSLA".to_string(),
                "MSFT".to_string(),
            ],
            ma_fast: 10,
            ma_mid: 20,
            ma_slow: 50,
            fibo_minor_period: 25,
            fibo_major_period: 90,
            fibo_source: FiboSource::Wick,
            volume_spike_threshold: 2.5,
            volume_sma_period: 20,
            rsi_period: 14,
            rsi_overbought: 65.0,
            daily_window_size: 90,
            intraday_window_size: 200,
            cooldown_secs: 300,
            min_confluence_score: 4,
            webhook_url: "http://127.0.0.1:8000/api/rt-signal".to_string(),
            hmac_secret_env: "RT_WEBHOOK_SECRET".to_string(),
            hmac_default_secret: "dev_secret_key_123".to_string(),
            webhook_max_retries: default_webhook_max_retries(),
            webhook_timeout_ms: default_webhook_timeout_ms(),
            fallback_jsonl_path: default_fallback_jsonl_path(),
            subgrade_jsonl_path: default_subgrade_jsonl_path(),
            binance_rest_base_url: default_binance_rest_base_url(),
            binance_ws_base_url: default_binance_ws_base_url(),
            alpaca_api_key_env: default_alpaca_api_key_env(),
            alpaca_api_secret_env: default_alpaca_api_secret_env(),
            alpaca_rest_base_url: default_alpaca_rest_base_url(),
            alpaca_ws_url: default_alpaca_ws_url(),
            alpaca_feed: default_alpaca_feed(),
            opening_bell_hold_mins: default_opening_bell_hold_mins(),
        }
    }
}

impl Config {
    /// Membaca dan memvalidasi konfigurasi dari file `config.toml`.
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, ConfigError> {
        let content =
            fs::read_to_string(path).map_err(|e| ConfigError::IoError(e.to_string()))?;
        Self::from_toml_str(&content)
    }

    /// Parsing string TOML ke struct `Config` lalu menjalankan validasi.
    pub fn from_toml_str(raw: &str) -> Result<Self, ConfigError> {
        let cfg: Config =
            toml::from_str(raw).map_err(|e| ConfigError::ParseError(e.to_string()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validasi parameter operasional agar engine tidak berjalan dalam kondisi korup.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.watchlist.is_empty() {
            return Err(ConfigError::ValidationError(
                "watchlist tidak boleh kosong".to_string(),
            ));
        }
        if self.watchlist.iter().any(|s| s.trim().is_empty()) {
            return Err(ConfigError::ValidationError(
                "watchlist mengandung simbol kosong".to_string(),
            ));
        }
        if self.volume_spike_threshold <= 0.0 || !self.volume_spike_threshold.is_finite() {
            return Err(ConfigError::ValidationError(
                "volume_spike_threshold harus > 0".to_string(),
            ));
        }
        if self.volume_sma_period == 0 {
            return Err(ConfigError::ValidationError(
                "volume_sma_period harus > 0".to_string(),
            ));
        }
        if self.ma_fast == 0 || self.ma_mid <= self.ma_fast || self.ma_slow <= self.ma_mid {
            return Err(ConfigError::ValidationError(
                "urutan periode MA harus 0 < ma_fast < ma_mid < ma_slow".to_string(),
            ));
        }
        if self.fibo_minor_period == 0 || self.fibo_major_period < self.fibo_minor_period {
            return Err(ConfigError::ValidationError(
                "fibo_minor_period harus > 0 dan <= fibo_major_period".to_string(),
            ));
        }
        if self.rsi_period == 0 || self.rsi_overbought <= 0.0 || self.rsi_overbought > 100.0 {
            return Err(ConfigError::ValidationError(
                "rsi_period harus > 0 dan rsi_overbought dalam rentang (0, 100]".to_string(),
            ));
        }
        if self.daily_window_size < self.fibo_major_period {
            return Err(ConfigError::ValidationError(
                "daily_window_size harus >= fibo_major_period".to_string(),
            ));
        }
        if self.intraday_window_size < self.ma_slow {
            return Err(ConfigError::ValidationError(
                "intraday_window_size harus >= ma_slow".to_string(),
            ));
        }
        if self.cooldown_secs == 0 {
            return Err(ConfigError::ValidationError(
                "cooldown_secs harus > 0".to_string(),
            ));
        }
        if self.min_confluence_score > 6 {
            return Err(ConfigError::ValidationError(
                "min_confluence_score maksimal 6".to_string(),
            ));
        }
        if !self.webhook_url.starts_with("http://") && !self.webhook_url.starts_with("https://") {
            return Err(ConfigError::ValidationError(
                "webhook_url harus diawali http:// atau https://".to_string(),
            ));
        }
        if self.hmac_secret_env.trim().is_empty() {
            return Err(ConfigError::ValidationError(
                "hmac_secret_env tidak boleh kosong".to_string(),
            ));
        }
        if self.webhook_timeout_ms == 0 {
            return Err(ConfigError::ValidationError(
                "webhook_timeout_ms harus > 0".to_string(),
            ));
        }
        Ok(())
    }

    /// Membaca secret HMAC dari environment variable dengan fallback ke default lokal.
    pub fn resolve_hmac_secret(&self) -> String {
        std::env::var(&self.hmac_secret_env)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| self.hmac_default_secret.clone())
    }

    /// Membaca kredensial Alpaca (`APCA_API_KEY_ID`, `APCA_API_SECRET_KEY`) dari ENV.
    pub fn resolve_alpaca_credentials(&self) -> Option<(String, String)> {
        let key = std::env::var(&self.alpaca_api_key_env)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty() && !v.starts_with("ISI_"))?;
        let secret = std::env::var(&self.alpaca_api_secret_env)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty() && !v.starts_with("ISI_"))?;
        Some((key, secret))
    }
}

