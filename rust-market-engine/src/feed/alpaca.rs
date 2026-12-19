use chrono::{DateTime, Duration as ChronoDuration, Utc};
use chrono_tz::America::New_York;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::config::Config;
use crate::engine::events::SignalPayload;
use crate::engine::window::Candle;
use crate::feed::binance::is_binance_symbol;
use crate::feed::MarketFeedAdapter;
use crate::signal::webhook::append_jsonl;
use crate::state::MarketState;

/// Menentukan apakah simbol termasuk saham AS (bukan pasangan kripto Binance).
pub fn is_us_equity_symbol(symbol: &str) -> bool {
    let trimmed = symbol.trim();
    !trimmed.is_empty()
        && !is_binance_symbol(trimmed)
        && trimmed.chars().all(|c| c.is_ascii_alphabetic() || c == '.')
}

#[derive(Debug, Deserialize)]
struct AlpacaRestBarsResponse {
    #[serde(default)]
    bars: HashMap<String, Vec<AlpacaBarDto>>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AlpacaBarDto {
    #[serde(rename = "t")]
    timestamp: String,
    #[serde(rename = "o")]
    open: f64,
    #[serde(rename = "h")]
    high: f64,
    #[serde(rename = "l")]
    low: f64,
    #[serde(rename = "c")]
    close: f64,
    #[serde(rename = "v")]
    volume: f64,
}

#[derive(Debug, Deserialize)]
struct AlpacaWsMessage {
    #[serde(rename = "T")]
    msg_type: String,
    #[serde(rename = "S", default)]
    symbol: Option<String>,
    #[serde(rename = "o", default)]
    open: Option<f64>,
    #[serde(rename = "h", default)]
    high: Option<f64>,
    #[serde(rename = "l", default)]
    low: Option<f64>,
    #[serde(rename = "c", default)]
    close: Option<f64>,
    #[serde(rename = "v", default)]
    volume: Option<f64>,
    #[serde(rename = "t", default)]
    timestamp: Option<String>,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    bars: Option<Vec<String>>,
    #[serde(rename = "dailyBars", default)]
    daily_bars: Option<Vec<String>>,
}

/// Pesan ter-parse dari stream WebSocket Alpaca v2 IEX (bar data & pesan kontrol).
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedAlpacaWsEvent {
    MinuteBar { symbol: String, candle: Candle },
    DailyBar { symbol: String, candle: Candle },
    Success { msg: String },
    Error { code: Option<i64>, msg: String },
    Subscription { bars: Vec<String>, daily_bars: Vec<String> },
    Other { msg_type: String },
}

/// Mem-parse array JSON yang dikirim server WebSocket Alpaca (`[{"T":"b",...}]`).
pub fn parse_alpaca_ws_messages(raw_json: &str) -> Result<Vec<ParsedAlpacaWsEvent>, String> {
    let msgs: Vec<AlpacaWsMessage> =
        serde_json::from_str(raw_json).map_err(|e| format!("JSON Alpaca WS invalid: {}", e))?;

    let mut out = Vec::with_capacity(msgs.len());
    for m in msgs {
        match m.msg_type.as_str() {
            "b" => {
                let symbol = m
                    .symbol
                    .ok_or_else(|| "Bar WS tanpa simbol".to_string())?
                    .to_ascii_uppercase();
                let ts_str = m
                    .timestamp
                    .ok_or_else(|| "Bar WS tanpa timestamp".to_string())?;
                let open_time = parse_rfc3339_ms(&ts_str)?;
                let candle = Candle {
                    open_time,
                    open: m.open.unwrap_or(0.0),
                    high: m.high.unwrap_or(0.0),
                    low: m.low.unwrap_or(0.0),
                    close: m.close.unwrap_or(0.0),
                    volume: m.volume.unwrap_or(0.0),
                };
                out.push(ParsedAlpacaWsEvent::MinuteBar { symbol, candle });
            }
            "d" => {
                let symbol = m
                    .symbol
                    .ok_or_else(|| "DailyBar WS tanpa simbol".to_string())?
                    .to_ascii_uppercase();
                let ts_str = m
                    .timestamp
                    .ok_or_else(|| "DailyBar WS tanpa timestamp".to_string())?;
                let open_time = parse_rfc3339_ms(&ts_str)?;
                let candle = Candle {
                    open_time,
                    open: m.open.unwrap_or(0.0),
                    high: m.high.unwrap_or(0.0),
                    low: m.low.unwrap_or(0.0),
                    close: m.close.unwrap_or(0.0),
                    volume: m.volume.unwrap_or(0.0),
                };
                out.push(ParsedAlpacaWsEvent::DailyBar { symbol, candle });
            }
            "success" => {
                out.push(ParsedAlpacaWsEvent::Success {
                    msg: m.msg.unwrap_or_default(),
                });
            }
            "error" => {
                out.push(ParsedAlpacaWsEvent::Error {
                    code: m.code,
                    msg: m.msg.unwrap_or_default(),
                });
            }
            "subscription" => {
                out.push(ParsedAlpacaWsEvent::Subscription {
                    bars: m.bars.unwrap_or_default(),
                    daily_bars: m.daily_bars.unwrap_or_default(),
                });
            }
            other => {
                out.push(ParsedAlpacaWsEvent::Other {
                    msg_type: other.to_string(),
                });
            }
        }
    }
    Ok(out)
}

/// Mem-parse respons REST `/v2/stocks/bars` Alpaca menjadi `HashMap<Symbol, Vec<Candle>>`.
pub fn parse_alpaca_rest_bars(
    raw_json: &str,
) -> Result<(HashMap<String, Vec<Candle>>, Option<String>), String> {
    let parsed: AlpacaRestBarsResponse =
        serde_json::from_str(raw_json).map_err(|e| format!("JSON Alpaca REST invalid: {}", e))?;

    let mut result = HashMap::new();
    for (sym, dtos) in parsed.bars {
        let mut candles = Vec::with_capacity(dtos.len());
        for dto in dtos {
            let open_time = parse_rfc3339_ms(&dto.timestamp)?;
            candles.push(Candle {
                open_time,
                open: dto.open,
                high: dto.high,
                low: dto.low,
                close: dto.close,
                volume: dto.volume,
            });
        }
        result.insert(sym.to_ascii_uppercase(), candles);
    }

    Ok((result, parsed.next_page_token))
}

fn parse_rfc3339_ms(ts: &str) -> Result<u64, String> {
    let dt = DateTime::parse_from_rfc3339(ts)
        .map_err(|e| format!("Gagal parse RFC3339 '{}': {}", ts, e))?;
    Ok(dt.timestamp_millis() as u64)
}

/// Mengagregasi stream bar 1-menit (`1Min`) dari Alpaca IEX menjadi candle `15m`
/// dengan penanda `is_closed` yang akurat.
#[derive(Debug, Default, Clone)]
pub struct BarAggregator15m {
    active: HashMap<String, Candle>,
}

impl BarAggregator15m {
    pub fn new() -> Self {
        Self {
            active: HashMap::new(),
        }
    }

    pub fn push_1m(&mut self, symbol: &str, bar_1m: Candle) -> Vec<(Candle, bool)> {
        let interval_ms: u64 = 900_000;
        let bucket_start = (bar_1m.open_time / interval_ms) * interval_ms;
        let is_terminal_minute = (bar_1m.open_time % interval_ms) >= 840_000;

        let mut updates = Vec::with_capacity(2);

        if let Some(prev) = self.active.get(symbol).copied() {
            if bucket_start < prev.open_time {
                return updates;
            }
            if bucket_start > prev.open_time {
                updates.push((prev, true));
                self.active.remove(symbol);
            }
        }

        let merged = if let Some(curr) = self.active.get_mut(symbol) {
            curr.high = curr.high.max(bar_1m.high);
            curr.low = curr.low.min(bar_1m.low);
            curr.close = bar_1m.close;
            curr.volume += bar_1m.volume;
            *curr
        } else {
            let fresh = Candle {
                open_time: bucket_start,
                open: bar_1m.open,
                high: bar_1m.high,
                low: bar_1m.low,
                close: bar_1m.close,
                volume: bar_1m.volume,
            };
            self.active.insert(symbol.to_string(), fresh);
            fresh
        };

        if is_terminal_minute {
            self.active.remove(symbol);
            updates.push((merged, true));
        } else {
            updates.push((merged, false));
        }

        updates
    }
}

/// Melacak `dailyBars` intraday Alpaca dan meneruskan candle 1D ke `SymbolEngine`
/// hanya setelah hari bursa berganti (`is_closed == true`).
#[derive(Debug, Default, Clone)]
pub struct DailyBarTracker {
    current_day: HashMap<String, Candle>,
}

impl DailyBarTracker {
    pub fn new() -> Self {
        Self {
            current_day: HashMap::new(),
        }
    }

    pub fn on_daily_bar(&mut self, symbol: &str, bar_1d: Candle) -> Option<Candle> {
        let mut closed_prev = None;
        if let Some(&prev) = self.current_day.get(symbol) {
            if bar_1d.open_time > prev.open_time {
                closed_prev = Some(prev);
            }
        }
        self.current_day.insert(symbol.to_string(), bar_1d);
        closed_prev
    }
}

/// Adapter Alpaca Market Data v2 (IEX) untuk saham AS.
#[derive(Debug, Clone)]
pub struct AlpacaFeedAdapter {
    pub cfg: Config,
    pub api_key: String,
    pub api_secret: String,
    http: Client,
}

impl AlpacaFeedAdapter {
    pub fn new(cfg: Config, api_key: String, api_secret: String) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(12))
            .build()
            .expect("Gagal membuat HTTP client untuk Alpaca REST");
        Self {
            cfg,
            api_key,
            api_secret,
            http,
        }
    }

    pub fn equity_symbols(&self) -> Vec<String> {
        self.cfg
            .watchlist
            .iter()
            .filter(|s| is_us_equity_symbol(s))
            .map(|s| s.trim().to_ascii_uppercase())
            .collect()
    }

    async fn fetch_bars(
        &self,
        symbols: &[String],
        timeframe: &str,
        start_utc: DateTime<Utc>,
        limit: usize,
    ) -> Result<HashMap<String, Vec<Candle>>, Box<dyn Error + Send + Sync>> {
        let mut combined: HashMap<String, Vec<Candle>> = HashMap::new();
        if symbols.is_empty() {
            return Ok(combined);
        }

        let url = format!(
            "{}/v2/stocks/bars",
            self.cfg.alpaca_rest_base_url.trim_end_matches('/')
        );
        let symbols_csv = symbols.join(",");
        let start_iso = start_utc.to_rfc3339();
        let limit_str = limit.to_string();
        let mut page_token: Option<String> = None;

        for _ in 0..6 {
            let mut params: Vec<(&str, String)> = vec![
                ("symbols", symbols_csv.clone()),
                ("timeframe", timeframe.to_string()),
                ("start", start_iso.clone()),
                ("limit", limit_str.clone()),
                ("feed", self.cfg.alpaca_feed.clone()),
                ("adjustment", "split".to_string()),
            ];
            if let Some(ref token) = page_token {
                params.push(("page_token", token.clone()));
            }

            let resp = self
                .http
                .get(&url)
                .header("APCA-API-KEY-ID", &self.api_key)
                .header("APCA-API-SECRET-KEY", &self.api_secret)
                .query(&params)
                .send()
                .await?;

            if !resp.status().is_success() {
                let status = resp.status();
                let err_txt = resp.text().await.unwrap_or_default();
                return Err(
                    format!("Alpaca REST {} error HTTP {}: {}", timeframe, status, err_txt).into(),
                );
            }

            let body = resp.text().await?;
            let (page_bars, next_token) = parse_alpaca_rest_bars(&body)?;
            for (sym, mut list) in page_bars {
                combined.entry(sym).or_default().append(&mut list);
            }

            if next_token.is_none() {
                break;
            }
            page_token = next_token;
        }

        for list in combined.values_mut() {
            list.sort_by_key(|c| c.open_time);
        }
        Ok(combined)
    }

    pub async fn reconcile_gaps(
        &self,
        state: &MarketState,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let symbols = self.equity_symbols();
        if symbols.is_empty() {
            return Ok(());
        }

        let start_15m = Utc::now() - ChronoDuration::days(5);
        let bars_15m = self.fetch_bars(&symbols, "15Min", start_15m, 1000).await?;
        for (sym, candles) in bars_15m {
            if let Some(mut eng) = state.get_mut(&sym) {
                let pairs: Vec<(Candle, bool)> = candles.into_iter().map(|c| (c, true)).collect();
                eng.warm_up_15m(&pairs);
            }
        }
        Ok(())
    }

    pub async fn process_ws_text(
        &self,
        raw_text: &str,
        state: &MarketState,
        aggregator: &mut BarAggregator15m,
        daily_tracker: &mut DailyBarTracker,
        tx: &mpsc::Sender<SignalPayload>,
    ) -> Result<(), String> {
        let events = parse_alpaca_ws_messages(raw_text)?;
        for ev in events {
            match ev {
                ParsedAlpacaWsEvent::DailyBar { symbol, candle } => {
                    if let Some(closed_day) = daily_tracker.on_daily_bar(&symbol, candle) {
                        if let Some(mut eng) = state.get_mut(&symbol) {
                            eng.on_1d_kline(closed_day, true);
                        }
                    }
                }
                ParsedAlpacaWsEvent::MinuteBar { symbol, candle } => {
                    let updates = aggregator.push_1m(&symbol, candle);
                    for (bar_15m, is_closed) in updates {
                        let Some(mut eng) = state.get_mut(&symbol) else {
                            continue;
                        };
                        let batch = eng.on_15m_kline_detailed(bar_15m, is_closed);
                        drop(eng);

                        for sig in batch.grade_a {
                            if let Err(err) = tx.try_send(sig) {
                                eprintln!("[ALPACA] Channel webhook penuh/tertutup: {}", err);
                            }
                        }
                        for sub in batch.sub_grade {
                            if let Err(io_err) =
                                append_jsonl(&self.cfg.subgrade_jsonl_path, &sub).await
                            {
                                eprintln!(
                                    "[ALPACA] Gagal menulis sub-grade JSONL ke {}: {}",
                                    self.cfg.subgrade_jsonl_path, io_err
                                );
                            }
                        }
                    }
                }
                ParsedAlpacaWsEvent::Success { msg } => {
                    println!("[ALPACA-WS] ACK success: {}", msg);
                }
                ParsedAlpacaWsEvent::Error { code, msg } => {
                    eprintln!("[ALPACA-WS] SERVER ERROR (code={:?}): {}", code, msg);
                }
                ParsedAlpacaWsEvent::Subscription { bars, daily_bars } => {
                    println!(
                        "[ALPACA-WS] Subscription terkonfirmasi -> bars={:?}, dailyBars={:?}",
                        bars, daily_bars
                    );
                }
                ParsedAlpacaWsEvent::Other { msg_type } => {
                    println!("[ALPACA-WS] Pesan kontrol lain: T={}", msg_type);
                }
            }
        }
        Ok(())
    }
}

impl MarketFeedAdapter for AlpacaFeedAdapter {
    async fn warm_up(&self, state: &MarketState) -> Result<(), Box<dyn Error + Send + Sync>> {
        let symbols = self.equity_symbols();
        if symbols.is_empty() {
            return Ok(());
        }

        let start_1d = Utc::now() - ChronoDuration::days(160);
        let bars_1d = self.fetch_bars(&symbols, "1Day", start_1d, 1000).await?;

        let start_15m = Utc::now() - ChronoDuration::days(16);
        let bars_15m = self.fetch_bars(&symbols, "15Min", start_15m, 1000).await?;

        let today_et = Utc::now().with_timezone(&New_York).date_naive();

        for sym in &symbols {
            if let Some(mut eng) = state.get_mut(sym) {
                if let Some(list_1d) = bars_1d.get(sym) {
                    for c in list_1d {
                        let bar_date_et = DateTime::from_timestamp_millis(c.open_time as i64)
                            .map(|dt| dt.with_timezone(&New_York).date_naive());
                        if bar_date_et.map_or(false, |d| d < today_et) {
                            eng.on_1d_kline(*c, true);
                        }
                    }
                } else {
                    eprintln!("[WARM-UP ALPACA] Peringatan: tidak ada data 1Day untuk {}", sym);
                }

                if let Some(list_15m) = bars_15m.get(sym) {
                    let tail_start = list_15m.len().saturating_sub(self.cfg.intraday_window_size);
                    let pairs: Vec<(Candle, bool)> = list_15m[tail_start..]
                        .iter()
                        .map(|&c| (c, true))
                        .collect();
                    eng.warm_up_15m(&pairs);
                } else {
                    eprintln!("[WARM-UP ALPACA] Peringatan: tidak ada data 15Min untuk {}", sym);
                }

                println!(
                    "[WARM-UP ALPACA] {} selesai: {}D closed, {}x15m dimuat",
                    sym,
                    eng.daily_closed.len(),
                    eng.candles_15m.len()
                );
            }
        }
        Ok(())
    }

    async fn run_stream(
        &self,
        state: Arc<MarketState>,
        tx: mpsc::Sender<SignalPayload>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let symbols = self.equity_symbols();
        if symbols.is_empty() {
            return Ok(());
        }

        let mut backoff_secs = 1u64;
        let mut is_reconnect = false;
        let mut aggregator = BarAggregator15m::new();
        let mut daily_tracker = DailyBarTracker::new();

        loop {
            if is_reconnect {
                println!("[ALPACA-WS] Reconnect: menjalankan gap reconciliation REST...");
                if let Err(err) = self.reconcile_gaps(&state).await {
                    eprintln!("[ALPACA-WS] Gap reconciliation gagal: {}", err);
                }
            }

            println!("[ALPACA-WS] Menghubungkan ke {}", self.cfg.alpaca_ws_url);
            match connect_async(&self.cfg.alpaca_ws_url).await {
                Ok((ws_stream, _)) => {
                    let (mut write, mut read) = ws_stream.split();

                    // 1. Kirim frame autentikasi terlebih dahulu
                    let auth_msg = json!({
                        "action": "auth",
                        "key": self.api_key,
                        "secret": self.api_secret
                    })
                    .to_string();
                    if let Err(err) = write.send(Message::Text(auth_msg)).await {
                        eprintln!("[ALPACA-WS] Gagal kirim auth: {}", err);
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }

                    // 2. Tunggu ACK "authenticated" sebelum mengirim subscribe
                    let mut authenticated = false;
                    let mut fatal_auth_err: Option<String> = None;

                    for _ in 0..8 {
                        match tokio::time::timeout(Duration::from_secs(10), read.next()).await {
                            Ok(Some(Ok(Message::Text(txt)))) => match parse_alpaca_ws_messages(&txt) {
                                Ok(events) => {
                                    for ev in events {
                                        match ev {
                                            ParsedAlpacaWsEvent::Success { msg } => {
                                                println!("[ALPACA-WS] ACK success: {}", msg);
                                                if msg.eq_ignore_ascii_case("authenticated") {
                                                    authenticated = true;
                                                }
                                            }
                                            ParsedAlpacaWsEvent::Error { code, msg } => {
                                                let detail =
                                                    format!("code={:?}, msg={}", code, msg);
                                                eprintln!("[ALPACA-WS] Auth error: {}", detail);
                                                if matches!(code, Some(401 | 402 | 403)) {
                                                    fatal_auth_err = Some(detail);
                                                }
                                                break;
                                            }
                                            other => {
                                                println!("[ALPACA-WS] Handshake event: {:?}", other);
                                            }
                                        }
                                    }
                                    if authenticated || fatal_auth_err.is_some() {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    eprintln!("[ALPACA-WS] Parse error saat handshake: {}", err);
                                    break;
                                }
                            },
                            Ok(Some(Ok(Message::Ping(payload)))) => {
                                let _ = write.send(Message::Pong(payload)).await;
                            }
                            Ok(Some(Ok(Message::Close(_)))) => {
                                eprintln!("[ALPACA-WS] Server menutup koneksi saat handshake.");
                                break;
                            }
                            Ok(Some(Err(err))) => {
                                eprintln!("[ALPACA-WS] Stream error saat handshake: {}", err);
                                break;
                            }
                            Ok(None) => {
                                eprintln!("[ALPACA-WS] EOF saat handshake.");
                                break;
                            }
                            Err(_) => {
                                eprintln!("[ALPACA-WS] Timeout menunggu ACK auth (10s).");
                                break;
                            }
                            _ => {}
                        }
                    }

                    if let Some(detail) = fatal_auth_err {
                        return Err(format!(
                            "Kredensial Alpaca ditolak permanen ({}) — stream saham AS dihentikan.",
                            detail
                        )
                        .into());
                    }

                    if !authenticated {
                        eprintln!(
                            "[ALPACA-WS] Autentikasi belum terkonfirmasi, coba ulang dalam {} detik...",
                            backoff_secs
                        );
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }

                    // 3. Subscribe bars (1m) & dailyBars setelah auth terkonfirmasi
                    let sub_msg = json!({
                        "action": "subscribe",
                        "bars": symbols,
                        "dailyBars": symbols
                    })
                    .to_string();
                    if let Err(err) = write.send(Message::Text(sub_msg)).await {
                        eprintln!("[ALPACA-WS] Gagal kirim subscribe: {}", err);
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }

                    println!("[ALPACA-WS] Terautentikasi, menunggu konfirmasi subscribe ({:?})...", symbols);
                    backoff_secs = 1;
                    is_reconnect = true;

                    // 4. Loop utama + keepalive ping setiap 30 detik
                    let mut ping_interval = tokio::time::interval(Duration::from_secs(30));
                    ping_interval.tick().await;

                    loop {
                        tokio::select! {
                            msg_opt = read.next() => {
                                match msg_opt {
                                    Some(Ok(Message::Text(txt))) => {
                                        if let Err(err) = self
                                            .process_ws_text(
                                                &txt,
                                                &state,
                                                &mut aggregator,
                                                &mut daily_tracker,
                                                &tx,
                                            )
                                            .await
                                        {
                                            eprintln!("[ALPACA-WS] Parse warning: {}", err);
                                        }
                                    }
                                    Some(Ok(Message::Ping(payload))) => {
                                        if let Err(err) = write.send(Message::Pong(payload)).await {
                                            eprintln!("[ALPACA-WS] Gagal kirim Pong: {}", err);
                                            break;
                                        }
                                    }
                                    Some(Ok(Message::Pong(_))) => {}
                                    Some(Ok(Message::Close(_))) => {
                                        eprintln!("[ALPACA-WS] Server menutup koneksi WebSocket.");
                                        break;
                                    }
                                    Some(Err(err)) => {
                                        eprintln!("[ALPACA-WS] Stream error: {}", err);
                                        break;
                                    }
                                    None => {
                                        eprintln!("[ALPACA-WS] Koneksi stream berakhir.");
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                            _ = ping_interval.tick() => {
                                if let Err(err) = write.send(Message::Ping(Vec::new())).await {
                                    eprintln!("[ALPACA-WS] Keepalive ping gagal (koneksi putus): {}", err);
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!("[ALPACA-WS] Gagal connect: {}", err);
                }
            }

            eprintln!(
                "[ALPACA-WS] Mencoba sambung ulang dalam {} detik...",
                backoff_secs
            );
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(30);
        }
    }
}