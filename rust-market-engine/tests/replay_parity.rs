use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use rust_market_engine::config::Config;
use rust_market_engine::engine::events::SignalEvent;
use rust_market_engine::engine::fibonacci::{compute_fibo, FiboSource};
use rust_market_engine::engine::indicators::rsi_wilder;
use rust_market_engine::engine::scorer::compute_confluence_score;
use rust_market_engine::engine::window::{Candle, CandleWindow};
use rust_market_engine::engine::SymbolEngine;
use rust_market_engine::feed::alpaca::{
    parse_alpaca_rest_bars, AlpacaFeedAdapter, BarAggregator15m, DailyBarTracker,
};
use rust_market_engine::feed::binance::{
    parse_binance_rest_klines, parse_binance_ws_kline, BinanceFeedAdapter,
};
use rust_market_engine::signal::cooldown::CooldownMap;
use rust_market_engine::signal::webhook::{
    dispatch_with_retry, sign_webhook_request, verify_webhook_signature, FallbackRecord,
};
use rust_market_engine::state::MarketState;

fn make_candle(open_time: u64, open: f64, high: f64, low: f64, close: f64, volume: f64) -> Candle {
    Candle {
        open_time,
        open,
        high,
        low,
        close,
        volume,
    }
}

/// Helper membangun 25 candle 1D tertutup dengan Swing High = 100.0 dan Swing Low = 60.0.
fn seed_25d_fibo_100_60(engine: &mut SymbolEngine) {
    let day_ms: u64 = 86_400_000;
    for i in 0..25u64 {
        let (high, low) = match i {
            3 => (100.0, 72.0), // Swing High = 100.0
            15 => (82.0, 60.0), // Swing Low = 60.0
            _ => (88.0, 68.0),
        };
        engine.on_1d_kline(
            make_candle(1_700_000_000_000 + i * day_ms, 75.0, high, low, 78.0, 10_000.0),
            true,
        );
    }
}

/// Test 1: Fibo Minor 25D — High 100, Low 60 -> 0.382=84.72, 0.5=80.00, 0.618=75.28, ext_1272=110.88.
#[test]
fn test_1_fibo_minor_25d_parity() {
    let mut daily = VecDeque::new();
    for i in 0..25u64 {
        let (high, low) = if i == 5 {
            (100.0, 70.0)
        } else if i == 18 {
            (85.0, 60.0)
        } else {
            (90.0, 65.0)
        };
        daily.push_back(make_candle(i * 86_400_000, 75.0, high, low, 80.0, 5_000.0));
    }

    let fibo = compute_fibo(&daily, 25, FiboSource::Wick).expect("Fibo 25D harus terhitung");
    let tol = 1e-6;

    assert!((fibo.lvl_382 - 84.72).abs() < tol, "lvl_382 = {}", fibo.lvl_382);
    assert!((fibo.lvl_500 - 80.00).abs() < tol, "lvl_500 = {}", fibo.lvl_500);
    assert!((fibo.lvl_618 - 75.28).abs() < tol, "lvl_618 = {}", fibo.lvl_618);
    assert!(
        (fibo.ext_1272 - 110.88).abs() < tol,
        "ext_1272 = {}",
        fibo.ext_1272
    );
}

/// Test 2: Idempotensi open_time — 2 tick di open_time sama, panjang window tetap dan data ter-update in-place.
#[test]
fn test_2_window_open_time_idempotency() {
    let mut win = CandleWindow::new(200);
    let t0 = 1_700_000_000_000;

    win.upsert(make_candle(t0, 100.0, 101.0, 99.0, 100.5, 50.0));
    assert_eq!(win.len(), 1);
    assert_eq!(win.last().unwrap().close, 100.5);

    win.upsert(make_candle(t0, 100.0, 103.0, 99.0, 102.8, 120.0));
    assert_eq!(win.len(), 1);
    assert_eq!(win.last().unwrap().close, 102.8);
    assert_eq!(win.last().unwrap().volume, 120.0);

    win.upsert(make_candle(t0 + 900_000, 102.8, 104.0, 102.0, 103.5, 80.0));
    assert_eq!(win.len(), 2);
}

/// Test 3: Edge-trigger Golden Pocket — transisi outside -> inside fire 1 sinyal; tick berikutnya di dalam zona tidak spam.
#[test]
fn test_3_edge_trigger_golden_pocket() {
    let cfg = Config::default();
    let mut engine = SymbolEngine::new("BTCUSDT", "binance", &cfg);
    seed_25d_fibo_100_60(&mut engine);

    let base_ts = 1_702_500_000_000u64;
    let step_15m = 900_000u64;
    for i in 0..55u64 {
        let c = 70.0 + ((i % 3) as f64) * 0.1;
        engine.on_15m_kline(
            make_candle(base_ts + i * step_15m, c, c + 0.3, c - 0.3, c, 100.0),
            true,
        );
    }

    let t0 = Instant::now();
    let tick1_ts = base_ts + 55 * step_15m;
    let signals_1 = engine.on_15m_kline_at(
        make_candle(tick1_ts, 71.0, 78.5, 71.0, 78.0, 120.0),
        false,
        t0,
    );
    assert_eq!(signals_1.len(), 1);
    assert_eq!(signals_1[0].event_type, SignalEvent::FiboBounceGoldenPocket);
    assert!(signals_1[0].confluence_score.total >= 4);

    let signals_2 = engine.on_15m_kline_at(
        make_candle(tick1_ts, 71.0, 80.0, 71.0, 79.5, 130.0),
        false,
        t0 + Duration::from_secs(305),
    );
    assert!(
        signals_2.is_empty(),
        "Tick lanjutan di dalam zona GP tidak boleh memicu sinyal ulang"
    );
}

/// Test 4: False breakdown — wick tembus low pada x:false tidak memicu invalidasi; candle close di bawah low memicu.
#[test]
fn test_4_anti_false_breakdown() {
    let cfg = Config::default();
    let mut engine = SymbolEngine::new("ETHUSDT", "binance", &cfg);
    seed_25d_fibo_100_60(&mut engine);

    let ts = 1_702_600_000_000u64;
    let t0 = Instant::now();

    let open_signals = engine.on_15m_kline_at(
        make_candle(ts, 62.0, 62.5, 57.5, 58.5, 500.0),
        false,
        t0,
    );
    assert!(
        !open_signals
            .iter()
            .any(|s| s.event_type == SignalEvent::FiboInvalidateLowerLow),
        "Candle open (is_closed=false) tidak boleh memicu FiboInvalidateLowerLow"
    );

    let closed_signals = engine.on_15m_kline_at(
        make_candle(ts, 62.0, 62.5, 57.5, 58.5, 650.0),
        true,
        t0 + Duration::from_secs(1),
    );
    assert_eq!(closed_signals.len(), 1);
    assert_eq!(
        closed_signals[0].event_type,
        SignalEvent::FiboInvalidateLowerLow
    );
    assert!(closed_signals[0].context.structure.unwrap().lower_low);
}

/// Test 5: Confluence score — setup lengkap -> skor 6; setup minimal (< 4) -> tidak dikirim webhook.
#[test]
fn test_5_confluence_score_grading() {
    let full = compute_confluence_score(true, true, true, true);
    assert_eq!(full.total, 6);
    assert!(full.is_grade_a());

    let minimal = compute_confluence_score(false, true, false, true);
    assert_eq!(minimal.total, 3);
    assert!(!minimal.is_grade_a());

    let cfg = Config::default();
    let mut engine = SymbolEngine::new("SOLUSDT", "binance", &cfg);
    seed_25d_fibo_100_60(&mut engine);

    let base_ts = 1_702_700_000_000u64;
    let step_15m = 900_000u64;
    for i in 0..55u64 {
        let c = 95.0 - (i as f64) * 0.5;
        engine.on_15m_kline(
            make_candle(base_ts + i * step_15m, c + 0.2, c + 0.4, c - 0.2, c, 100.0),
            true,
        );
    }

    let low_grade_signals = engine.on_15m_kline(
        make_candle(base_ts + 55 * step_15m, 67.5, 68.0, 67.0, 67.2, 300.0),
        false,
    );
    assert!(
        low_grade_signals.is_empty(),
        "Sinyal dengan Confluence Score < 4 tidak boleh lolos filter Grade A"
    );
}

/// Test 6: RSI14 Wilder — validasi terhadap perhitungan manual Wilder SMMA.
#[test]
fn test_6_rsi14_wilder_parity() {
    let mut up_candles = VecDeque::new();
    for i in 0..15u64 {
        let price = 100.0 + i as f64;
        up_candles.push_back(make_candle(i * 900_000, price, price, price, price, 10.0));
    }
    let rsi_up = rsi_wilder(&up_candles, 14, false).expect("RSI harus terhitung");
    assert!((rsi_up - 100.0).abs() < 1e-6);

    let closes = [
        44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08, 45.89, 46.03, 45.61,
        46.28, 46.28, 46.00,
    ];
    let mut mixed = VecDeque::new();
    for (idx, &c) in closes.iter().enumerate() {
        mixed.push_back(make_candle((idx as u64) * 900_000, c, c, c, c, 100.0));
    }

    let expected_rsi = 66.24961855355508;
    let actual_rsi = rsi_wilder(&mixed, 14, false).expect("RSI mixed harus terhitung");
    assert!(
        (actual_rsi - expected_rsi).abs() < 1e-6,
        "actual = {}, expected = {}",
        actual_rsi,
        expected_rsi
    );
}

/// Test 7: Cooldown — fire pertama true, fire kedua dalam 300 detik false, setelah 300 detik true.
#[test]
fn test_7_cooldown_300_seconds() {
    let mut cd = CooldownMap::new(300);
    let t0 = Instant::now();

    assert!(cd.try_fire("BTCUSDT", "volume_spike", t0));
    assert!(!cd.try_fire("BTCUSDT", "volume_spike", t0 + Duration::from_secs(120)));
    assert!(cd.try_fire("ETHUSDT", "volume_spike", t0 + Duration::from_secs(120)));
    assert!(cd.try_fire(
        "BTCUSDT",
        "fibo_bounce_golden_pocket",
        t0 + Duration::from_secs(120)
    ));
    assert!(cd.try_fire("BTCUSDT", "volume_spike", t0 + Duration::from_secs(300)));
}

/// Test 8: HMAC-SHA256 Webhook signature atas "{ts}.{body}" & anti-replay +-5 menit.
#[test]
fn test_8_webhook_hmac_and_antireplay() {
    let secret = "dev_secret_key_123";
    let body = r#"{"symbol":"BTCUSDT","score":5}"#;
    let now_ms = 1_765_800_000_000i64;

    let sig = sign_webhook_request(secret, now_ms, body);
    assert!(sig.starts_with("sha256="));

    assert!(verify_webhook_signature(
        secret,
        now_ms,
        body,
        &sig,
        now_ms + 299_000
    ));
    assert!(!verify_webhook_signature(
        secret,
        now_ms,
        body,
        &sig,
        now_ms + 301_000
    ));
    assert!(!verify_webhook_signature(
        secret,
        now_ms,
        r#"{"symbol":"BTCUSDT","score":6}"#,
        &sig,
        now_ms
    ));
}

/// Test 9: Webhook retry & fallback JSONL saat endpoint gagal, lalu sukses 202 Accepted.
#[tokio::test]
async fn test_9_webhook_retry_and_jsonl_fallback() {
    let cfg = Config::default();
    let mut engine = SymbolEngine::new("BTCUSDT", "binance", &cfg);
    seed_25d_fibo_100_60(&mut engine);

    let base_ts = 1_702_500_000_000u64;
    let step_15m = 900_000u64;
    for i in 0..55u64 {
        let c = 70.0;
        engine.on_15m_kline(
            make_candle(base_ts + i * step_15m, c, c + 0.2, c - 0.2, c, 100.0),
            true,
        );
    }
    let payload = engine.on_15m_kline(
        make_candle(base_ts + 55 * step_15m, 71.0, 78.5, 71.0, 78.0, 300.0),
        false,
    )[0]
        .clone();

    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap();

    let temp_fallback: PathBuf = std::env::temp_dir().join(format!(
        "test_fallback_{}.jsonl",
        Utc::now().timestamp_nanos_opt().unwrap_or(1)
    ));
    let fallback_str = temp_fallback.to_str().unwrap();

    let res_fail = dispatch_with_retry(
        &client,
        "http://127.0.0.1:9/api/rt-signal",
        "dev_secret_key_123",
        1,
        fallback_str,
        &payload,
    )
    .await;
    assert!(res_fail.is_err());

    let saved = tokio::fs::read_to_string(&temp_fallback)
        .await
        .expect("File fallback JSONL harus tercipta");
    let parsed_fb: FallbackRecord = serde_json::from_str(saved.trim()).unwrap();
    assert_eq!(parsed_fb.attempts, 2);
    assert_eq!(parsed_fb.payload.symbol, "BTCUSDT");
    let _ = tokio::fs::remove_file(&temp_fallback).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hit_count = Arc::new(AtomicUsize::new(0));
    let hit_clone = hit_count.clone();

    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = vec![0u8; 8192];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let req_str = String::from_utf8_lossy(&buf[..n]);
            assert!(req_str
                .to_ascii_lowercase()
                .contains("x-signature-256: sha256="));
            assert!(req_str.to_ascii_lowercase().contains("x-timestamp:"));
            hit_clone.fetch_add(1, Ordering::SeqCst);

            let resp = "HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
            let _ = socket.write_all(resp.as_bytes()).await;
        }
    });

    let url = format!("http://{}/api/rt-signal", addr);
    let res_ok = dispatch_with_retry(
        &client,
        &url,
        "dev_secret_key_123",
        1,
        fallback_str,
        &payload,
    )
    .await;
    assert!(res_ok.is_ok());
    assert_eq!(hit_count.load(Ordering::SeqCst), 1);
}

/// Test 10: Parser Binance WS/REST + routing sub-grade (< 4) ke JSONL lokal tanpa HTTP.
#[tokio::test]
async fn test_10_binance_parser_and_subgrade_jsonl() {
    let now_ms = 1_700_086_400_000u64;
    let rest_json = r#"[
        [1700000000000, "60.0", "100.0", "60.0", "80.0", "1000.0", 1700086399999],
        [1700086400000, "80.0", "85.0", "79.0", "82.0", "200.0", 1700172799999]
    ]"#;
    let rows: Vec<Vec<serde_json::Value>> = serde_json::from_str(rest_json).unwrap();
    let closed_only = parse_binance_rest_klines(&rows, now_ms, true).unwrap();
    assert_eq!(closed_only.len(), 1);
    assert_eq!(closed_only[0].0.high, 100.0);

    let temp_sub: PathBuf = std::env::temp_dir().join(format!(
        "test_subgrade_{}.jsonl",
        Utc::now().timestamp_nanos_opt().unwrap_or(2)
    ));
    let mut cfg = Config::default();
    cfg.subgrade_jsonl_path = temp_sub.to_string_lossy().to_string();

    let state = MarketState::new();
    let mut engine = SymbolEngine::new("SOLUSDT", "binance", &cfg);
    seed_25d_fibo_100_60(&mut engine);

    let base_ts = 1_702_700_000_000u64;
    let step_15m = 900_000u64;
    for i in 0..55u64 {
        let c = 95.0 - (i as f64) * 0.5;
        engine.on_15m_kline(
            make_candle(base_ts + i * step_15m, c + 0.2, c + 0.4, c - 0.2, c, 100.0),
            true,
        );
    }
    state.insert("SOLUSDT".to_string(), engine);

    let ws_msg = format!(
        r#"{{"stream":"solusdt@kline_15m","data":{{"s":"SOLUSDT","k":{{"t":{},"i":"15m","o":"67.5","h":"68.0","l":"67.0","c":"67.2","v":"300.0","x":false}}}}}}"#,
        base_ts + 55 * step_15m
    );
    let parsed_ws = parse_binance_ws_kline(&ws_msg).unwrap();
    assert_eq!(parsed_ws.symbol, "SOLUSDT");

    let (tx, mut rx) = mpsc::channel(16);
    let adapter = BinanceFeedAdapter::new(cfg);
    adapter.process_ws_text(&ws_msg, &state, &tx).await.unwrap();

    assert!(rx.try_recv().is_err());

    let sub_line = tokio::fs::read_to_string(&temp_sub)
        .await
        .expect("Sub-grade JSONL harus tercipta");
    assert!(sub_line.contains("\"symbol\":\"SOLUSDT\""));
    assert!(sub_line.contains("\"total\":3"));
    let _ = tokio::fs::remove_file(&temp_sub).await;
}

/// Test 11: Saham AS (Alpaca) — tahan sinyal breakout pada 15 menit pertama opening bell (21:30-21:45 WIB),
/// namun lepaskan setelah menit ke-15 dan tetap teruskan sinyal invalidation risiko.
#[test]
fn test_11_alpaca_opening_bell_breakout_filter() {
    let cfg = Config::default();
    let mut engine = SymbolEngine::new("NVDA", "alpaca", &cfg);
    seed_25d_fibo_100_60(&mut engine); // ext_1272 = 110.88, fibo_low = 60.0

    // Seed 55 candle 15m di sekitar harga 90.0 (MA50 ~ 90.0)
    let seed_start = Utc
        .with_ymd_and_hms(2026, 12, 14, 15, 0, 0)
        .unwrap()
        .timestamp_millis() as u64;
    for i in 0..55u64 {
        engine.on_15m_kline(
            {
            let c = if i % 2 == 0 { 82.0 } else { 98.0 };
            make_candle(seed_start + i * 900_000, c, c + 0.5, c - 0.5, c, 100.0)
        },
            true,
        );
    }

    // Selasa, 15 Des 2026 14:35 UTC = 09:35 EST = 21:35 WIB (5 menit setelah opening bell!)
    let opening_bell_5m = Utc
        .with_ymd_and_hms(2026, 12, 15, 14, 35, 0)
        .unwrap()
        .timestamp_millis() as u64;
    assert!(engine.is_us_opening_bell_hold(opening_bell_5m));

    // Breakout menembus ext_1272 (112.0 >= 110.88) + volume spike 4x -> HARUS DITAHAN di 15 menit pertama!
    let held_signals = engine.on_15m_kline(
        make_candle(opening_bell_5m, 105.0, 113.0, 105.0, 112.0, 400.0),
        false,
    );
    assert!(
        held_signals.is_empty(),
        "Breakout NVDA di 21:35 WIB (15m pertama opening bell) wajib ditahan"
    );

    // Selasa, 15 Des 2026 14:46 UTC = 09:46 EST = 21:46 WIB (menit ke-16 -> jendela hold sudah lewat)
    let after_hold_16m = Utc
        .with_ymd_and_hms(2026, 12, 15, 14, 46, 0)
        .unwrap()
        .timestamp_millis() as u64;
    assert!(!engine.is_us_opening_bell_hold(after_hold_16m));

    // Breakout volume spike setelah 21:45 WIB -> BOLEH LEWAT (Grade A: Vol +2, Above MA50 +1, RSI < 65 +1 = 4)
    let released_signals = engine.on_15m_kline(
        make_candle(after_hold_16m, 91.0, 92.0, 90.5, 91.5, 450.0),
        false,
    );
    assert!(
        released_signals
            .iter()
            .any(|s| s.event_type == SignalEvent::VolumeSpike),
        "Breakout setelah 15 menit pertama opening bell harus dilepas"
    );

    // Uji perlindungan risiko: FiboInvalidateLowerLow tetap aktif bahkan di 5 menit pertama opening bell!
    let mut risk_engine = SymbolEngine::new("AAPL", "alpaca", &cfg);
    seed_25d_fibo_100_60(&mut risk_engine);
    let risk_signals = risk_engine.on_15m_kline(
        make_candle(opening_bell_5m, 62.0, 62.5, 57.0, 58.0, 500.0),
        true,
    );
    assert_eq!(risk_signals.len(), 1);
    assert_eq!(
        risk_signals[0].event_type,
        SignalEvent::FiboInvalidateLowerLow
    );
}

/// Test 12: Parser REST Alpaca v2 + Aggregator 1m -> 15m WebSocket IEX.
#[tokio::test]
async fn test_12_alpaca_rest_parser_and_1m_aggregator() {
    // 12a. Parse REST /v2/stocks/bars
    let rest_json = r#"{
        "bars": {
            "NVDA": [
                { "t": "2026-12-14T14:30:00Z", "o": 135.0, "h": 136.5, "l": 134.8, "c": 136.0, "v": 1500000 }
            ]
        },
        "next_page_token": null
    }"#;
    let (bars_map, next_tok) = parse_alpaca_rest_bars(rest_json).unwrap();
    assert!(next_tok.is_none());
    assert_eq!(bars_map["NVDA"].len(), 1);
    assert_eq!(bars_map["NVDA"][0].close, 136.0);

    // 12b. Agregasi 1m -> 15m (menit ke-0 membentuk candle open, menit ke-14 menutup candle 15m)
    let mut agg = BarAggregator15m::new();
    let t_min0 = Utc
        .with_ymd_and_hms(2026, 12, 15, 15, 0, 0)
        .unwrap()
        .timestamp_millis() as u64;
    let t_min14 = Utc
        .with_ymd_and_hms(2026, 12, 15, 15, 14, 0)
        .unwrap()
        .timestamp_millis() as u64;

    let u1 = agg.push_1m("NVDA", make_candle(t_min0, 140.0, 141.0, 139.5, 140.5, 1000.0));
    assert_eq!(u1.len(), 1);
    assert_eq!(u1[0].0.open_time, t_min0);
    assert!(!u1[0].1); // masih open

    let u2 = agg.push_1m("NVDA", make_candle(t_min14, 140.5, 143.0, 140.0, 142.5, 2500.0));
    assert_eq!(u2.len(), 1);
    assert_eq!(u2[0].0.open, 140.0);
    assert_eq!(u2[0].0.high, 143.0);
    assert_eq!(u2[0].0.low, 139.5);
    assert_eq!(u2[0].0.close, 142.5);
    assert_eq!(u2[0].0.volume, 3500.0);
    assert!(u2[0].1); // resmi closed di menit ke-14!

    // 12c. End-to-end process_ws_text Alpaca
    let cfg = Config::default();
    let state = MarketState::new();
    state.insert("NVDA".to_string(), SymbolEngine::new("NVDA", "alpaca", &cfg));

    let adapter = AlpacaFeedAdapter::new(cfg, "test_key".into(), "test_secret".into());
    let (tx, _rx) = mpsc::channel(8);
    let mut daily_tracker = DailyBarTracker::new();

    let ws_frame = r#"[{"T":"b","S":"NVDA","o":142.5,"h":143.2,"l":142.1,"c":143.0,"v":1200,"t":"2026-12-15T15:15:00Z"}]"#;
    adapter
        .process_ws_text(ws_frame, &state, &mut agg, &mut daily_tracker, &tx)
        .await
        .unwrap();

    let eng = state.get("NVDA").unwrap();
    assert_eq!(eng.candles_15m.len(), 1);
    assert_eq!(eng.candles_15m.last().unwrap().close, 143.0);
}


/// Test 13: Parser pesan kontrol Alpaca WS (connected, authenticated, subscription, error).
#[test]
fn test_13_alpaca_ws_control_and_error_parsing() {
    use rust_market_engine::feed::alpaca::{parse_alpaca_ws_messages, ParsedAlpacaWsEvent};

    let frames = r#"[
        {"T":"success","msg":"connected"},
        {"T":"success","msg":"authenticated"},
        {"T":"subscription","bars":["NVDA","AAPL"],"dailyBars":["NVDA"]},
        {"T":"error","code":402,"msg":"auth failed"}
    ]"#;
    let parsed = parse_alpaca_ws_messages(frames).expect("Control frame harus ter-parse");
    assert_eq!(parsed.len(), 4);
    assert_eq!(
        parsed[0],
        ParsedAlpacaWsEvent::Success {
            msg: "connected".to_string()
        }
    );
    assert_eq!(
        parsed[1],
        ParsedAlpacaWsEvent::Success {
            msg: "authenticated".to_string()
        }
    );
    assert_eq!(
        parsed[2],
        ParsedAlpacaWsEvent::Subscription {
            bars: vec!["NVDA".to_string(), "AAPL".to_string()],
            daily_bars: vec!["NVDA".to_string()]
        }
    );
    assert_eq!(
        parsed[3],
        ParsedAlpacaWsEvent::Error {
            code: Some(402),
            msg: "auth failed".to_string()
        }
    );
}