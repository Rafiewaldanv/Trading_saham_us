use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::config::Config;
use crate::engine::events::SignalPayload;
use crate::engine::window::Candle;
use crate::feed::MarketFeedAdapter;
use crate::signal::webhook::append_jsonl;
use crate::state::MarketState;

/// Menentukan apakah simbol termasuk pasangan kripto Binance (bukan ticker saham AS seperti NVDA/AAPL).
pub fn is_binance_symbol(symbol: &str) -> bool {
    let upper = symbol.trim().to_ascii_uppercase();
    upper.ends_with("USDT")
        || upper.ends_with("USDC")
        || upper.ends_with("BUSD")
        || upper.ends_with("BTC")
        || upper.ends_with("ETH")
}

/// Struktur pesan combined stream Binance (`wss://stream.binance.com:9443/stream?streams=...`).
#[derive(Debug, Deserialize)]
struct CombinedStreamEnvelope {
    data: BinanceKlineEvent,
}

#[derive(Debug, Deserialize)]
struct BinanceKlineEvent {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "k")]
    kline: BinanceKlinePayload,
}

#[derive(Debug, Deserialize)]
struct BinanceKlinePayload {
    #[serde(rename = "t")]
    open_time: u64,
    #[serde(rename = "i")]
    interval: String,
    #[serde(rename = "o")]
    open: String,
    #[serde(rename = "h")]
    high: String,
    #[serde(rename = "l")]
    low: String,
    #[serde(rename = "c")]
    close: String,
    #[serde(rename = "v")]
    volume: String,
    #[serde(rename = "x")]
    is_closed: bool,
}

/// Hasil parsing satu pesan WebSocket Binance kline.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedWsKline {
    pub symbol: String,
    pub interval: String,
    pub candle: Candle,
    pub is_closed: bool,
}

/// Mem-parse raw JSON dari Binance combined stream (`@kline_15m` / `@kline_1d`).
pub fn parse_binance_ws_kline(raw_json: &str) -> Result<ParsedWsKline, String> {
    let env: CombinedStreamEnvelope =
        serde_json::from_str(raw_json).map_err(|e| format!("JSON WS tidak valid: {}", e))?;
    let k = env.data.kline;

    let open = k.open.parse::<f64>().map_err(|e| format!("open invalid: {}", e))?;
    let high = k.high.parse::<f64>().map_err(|e| format!("high invalid: {}", e))?;
    let low = k.low.parse::<f64>().map_err(|e| format!("low invalid: {}", e))?;
    let close = k.close.parse::<f64>().map_err(|e| format!("close invalid: {}", e))?;
    let volume = k
        .volume
        .parse::<f64>()
        .map_err(|e| format!("volume invalid: {}", e))?;

    Ok(ParsedWsKline {
        symbol: env.data.symbol.to_ascii_uppercase(),
        interval: k.interval,
        candle: Candle {
            open_time: k.open_time,
            open,
            high,
            low,
            close,
            volume,
        },
        is_closed: k.is_closed,
    })
}

/// Mem-parse respons array kline dari Binance REST `/api/v3/klines`.
/// Mengembalikan pasangan `(Candle, is_closed)` berdasarkan `close_time < now_ms`.
pub fn parse_binance_rest_klines(
    rows: &[Vec<Value>],
    now_ms: u64,
    only_closed: bool,
) -> Result<Vec<(Candle, bool)>, String> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() < 7 {
            return Err("Baris kline Binance REST kurang dari 7 kolom".to_string());
        }
        let open_time = row[0]
            .as_u64()
            .ok_or_else(|| "open_time bukan u64".to_string())?;
        let open = parse_json_f64(&row[1], "open")?;
        let high = parse_json_f64(&row[2], "high")?;
        let low = parse_json_f64(&row[3], "low")?;
        let close = parse_json_f64(&row[4], "close")?;
        let volume = parse_json_f64(&row[5], "volume")?;
        let close_time = row[6]
            .as_u64()
            .ok_or_else(|| "close_time bukan u64".to_string())?;

        let is_closed = close_time < now_ms;
        if only_closed && !is_closed {
            continue;
        }
        out.push((
            Candle {
                open_time,
                open,
                high,
                low,
                close,
                volume,
            },
            is_closed,
        ));
    }
    Ok(out)
}

fn parse_json_f64(val: &Value, field: &str) -> Result<f64, String> {
    if let Some(s) = val.as_str() {
        s.parse::<f64>()
            .map_err(|e| format!("Gagal parse {}='{}': {}", field, s, e))
    } else if let Some(n) = val.as_f64() {
        Ok(n)
    } else {
        Err(format!("Field {} bukan string/angka", field))
    }
}

/// Adapter Binance Spot (REST Warm-Up, Combined WebSocket Stream, & Gap Reconciliation).
#[derive(Debug, Clone)]
pub struct BinanceFeedAdapter {
    pub cfg: Config,
    http: Client,
}

impl BinanceFeedAdapter {
    pub fn new(cfg: Config) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("Gagal membuat HTTP client untuk Binance REST");
        Self { cfg, http }
    }

    /// Daftar simbol Binance dari watchlist konfigurasi.
    pub fn crypto_symbols(&self) -> Vec<String> {
        self.cfg
            .watchlist
            .iter()
            .filter(|s| is_binance_symbol(s))
            .map(|s| s.trim().to_ascii_uppercase())
            .collect()
    }

    /// Membangun URL combined stream Binance untuk `@kline_15m` dan `@kline_1d`.
    pub fn build_combined_ws_url(&self) -> String {
        let streams: Vec<String> = self
            .crypto_symbols()
            .into_iter()
            .flat_map(|sym| {
                let lower = sym.to_ascii_lowercase();
                [format!("{}@kline_15m", lower), format!("{}@kline_1d", lower)]
            })
            .collect();
        format!(
            "{}/stream?streams={}",
            self.cfg.binance_ws_base_url.trim_end_matches('/'),
            streams.join("/")
        )
    }

    async fn fetch_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: usize,
        start_time: Option<u64>,
        only_closed: bool,
    ) -> Result<Vec<(Candle, bool)>, Box<dyn Error + Send + Sync>> {
        let url = format!(
            "{}/api/v3/klines",
            self.cfg.binance_rest_base_url.trim_end_matches('/')
        );
        let limit_str = limit.to_string();
        let mut params: Vec<(&str, String)> = vec![
            ("symbol", symbol.to_string()),
            ("interval", interval.to_string()),
            ("limit", limit_str),
        ];
        if let Some(st) = start_time {
            params.push(("startTime", st.to_string()));
        }

        let resp = self.http.get(&url).query(&params).send().await?;
        if !resp.status().is_success() {
            return Err(format!(
                "Binance REST error untuk {} {}: HTTP {}",
                symbol,
                interval,
                resp.status()
            )
            .into());
        }

        let rows: Vec<Vec<Value>> = resp.json().await?;
        let now_ms = Utc::now().timestamp_millis() as u64;
        let parsed = parse_binance_rest_klines(&rows, now_ms, only_closed)?;
        Ok(parsed)
    }

    /// Menambal gap candle setelah koneksi WebSocket terputus dan tersambung ulang.
    pub async fn reconcile_gaps(
        &self,
        state: &MarketState,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        for symbol in self.crypto_symbols() {
            let (last_1d, last_15m) = if let Some(eng) = state.get(&symbol) {
                (eng.last_closed_1d_open_time, eng.last_closed_15m_open_time)
            } else {
                continue;
            };

            if let Some(start_1d) = last_1d {
                let klines_1d = self
                    .fetch_klines(&symbol, "1d", self.cfg.daily_window_size + 1, Some(start_1d), true)
                    .await?;
                if let Some(mut eng) = state.get_mut(&symbol) {
                    for (c, closed) in klines_1d {
                        eng.on_1d_kline(c, closed);
                    }
                }
            }

            if let Some(start_15m) = last_15m {
                let klines_15m = self
                    .fetch_klines(
                        &symbol,
                        "15m",
                        self.cfg.intraday_window_size,
                        Some(start_15m),
                        true,
                    )
                    .await?;
                if let Some(mut eng) = state.get_mut(&symbol) {
                    eng.warm_up_15m(&klines_15m);
                }
            }
        }
        Ok(())
    }

    /// Memproses satu payload teks dari WebSocket Binance dan mendistribusikan sinyal.
    pub async fn process_ws_text(
        &self,
        raw_text: &str,
        state: &MarketState,
        tx: &mpsc::Sender<SignalPayload>,
    ) -> Result<(), String> {
        let parsed = parse_binance_ws_kline(raw_text)?;
        let Some(mut engine) = state.get_mut(&parsed.symbol) else {
            return Ok(());
        };

        match parsed.interval.as_str() {
            "1d" => {
                engine.on_1d_kline(parsed.candle, parsed.is_closed);
            }
            "15m" => {
                let batch = engine.on_15m_kline_detailed(parsed.candle, parsed.is_closed);
                // Lepas lock DashMap sebelum melakukan operasi async I/O
                drop(engine);

                for sig in batch.grade_a {
                    if let Err(err) = tx.try_send(sig) {
                        eprintln!("[BINANCE] Channel webhook penuh/tertutup: {}", err);
                    }
                }

                for sub in batch.sub_grade {
                    if let Err(io_err) = append_jsonl(&self.cfg.subgrade_jsonl_path, &sub).await {
                        eprintln!(
                            "[BINANCE] Gagal menulis sub-grade JSONL ke {}: {}",
                            self.cfg.subgrade_jsonl_path, io_err
                        );
                    }
                }
            }
            _ => {}
        }

        Ok(())
    }
}

impl MarketFeedAdapter for BinanceFeedAdapter {
    /// Warm-up 90 candle 1D tertutup + 200 candle 15m per simbol sebelum WebSocket dibuka.
    async fn warm_up(&self, state: &MarketState) -> Result<(), Box<dyn Error + Send + Sync>> {
        let symbols = self.crypto_symbols();
        for symbol in symbols {
            // Tarik daily_window_size + 1 agar setelah filter candle aktif tersisa 90 candle tertutup
            let klines_1d = self
                .fetch_klines(&symbol, "1d", self.cfg.daily_window_size + 1, None, true)
                .await?;
            let klines_15m = self
                .fetch_klines(&symbol, "15m", self.cfg.intraday_window_size, None, false)
                .await?;

            if let Some(mut eng) = state.get_mut(&symbol) {
                for (c, closed) in &klines_1d {
                    eng.on_1d_kline(*c, *closed);
                }
                eng.warm_up_15m(&klines_15m);
                println!(
                    "[WARM-UP] {} selesai: {}D closed, {}x15m dimuat",
                    symbol,
                    eng.daily_closed.len(),
                    eng.candles_15m.len()
                );
            }
        }
        Ok(())
    }

    /// Loop WebSocket real-time dengan auto-reconnect exponential backoff + gap reconciliation.
    async fn run_stream(
        &self,
        state: Arc<MarketState>,
        tx: mpsc::Sender<SignalPayload>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let ws_url = self.build_combined_ws_url();
        let mut backoff_secs = 1u64;
        let mut is_reconnect = false;

        loop {
            if is_reconnect {
                println!("[BINANCE-WS] Reconnect: menjalankan gap reconciliation REST...");
                if let Err(err) = self.reconcile_gaps(&state).await {
                    eprintln!("[BINANCE-WS] Gap reconciliation gagal: {}", err);
                }
            }

            println!("[BINANCE-WS] Menghubungkan ke {}", ws_url);
            match connect_async(&ws_url).await {
                Ok((ws_stream, _)) => {
                    println!("[BINANCE-WS] Terhubung! Streaming real-time aktif.");
                    backoff_secs = 1;
                    is_reconnect = true;

                    let (mut write, mut read) = ws_stream.split();
                    while let Some(msg_res) = read.next().await {
                        match msg_res {
                            Ok(Message::Text(txt)) => {
                                if let Err(err) = self.process_ws_text(&txt, &state, &tx).await {
                                    eprintln!("[BINANCE-WS] Parse warning: {}", err);
                                }
                            }
                            Ok(Message::Ping(payload)) => {
                                let _ = write.send(Message::Pong(payload)).await;
                            }
                            Ok(Message::Close(_)) => {
                                eprintln!("[BINANCE-WS] Server menutup koneksi WebSocket.");
                                break;
                            }
                            Err(err) => {
                                eprintln!("[BINANCE-WS] Stream error: {}", err);
                                break;
                            }
                            _ => {}
                        }
                    }
                }
                Err(err) => {
                    eprintln!("[BINANCE-WS] Gagal connect: {}", err);
                }
            }

            eprintln!(
                "[BINANCE-WS] Mencoba sambung ulang dalam {} detik...",
                backoff_secs
            );
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(30);
        }
    }
}
