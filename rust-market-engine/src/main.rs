use chrono::{FixedOffset, Utc};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

use rust_market_engine::config::Config;
use rust_market_engine::engine::events::SignalPayload;
use rust_market_engine::engine::SymbolEngine;
use rust_market_engine::feed::alpaca::{is_us_equity_symbol, AlpacaFeedAdapter};
use rust_market_engine::feed::binance::{is_binance_symbol, BinanceFeedAdapter};
use rust_market_engine::feed::MarketFeedAdapter;
use rust_market_engine::signal::webhook::run_webhook_worker;
use rust_market_engine::state::MarketState;

/// Memuat file `.env` tanpa menimpa environment variable yang sudah aktif di OS/terminal.
fn load_dotenv_if_present(candidates: &[&str]) {
    for rel in candidates {
        let path = Path::new(rel);
        if !path.is_file() {
            continue;
        }
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };
        let mut loaded = 0usize;
        for raw_line in content.lines() {
            let line = raw_line.trim_start_matches('\u{feff}').trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
            let Some((raw_key, raw_val)) = line.split_once('=') else {
                continue;
            };
            let key = raw_key.trim();
            let mut val = raw_val.trim();
            if ((val.starts_with('"') && val.ends_with('"'))
                || (val.starts_with('\'') && val.ends_with('\'')))
                && val.len() >= 2
            {
                val = &val[1..val.len() - 1];
            }
            if key.is_empty() || val.is_empty() {
                continue;
            }
            let already_set = std::env::var(key)
                .ok()
                .map_or(false, |v| !v.trim().is_empty());
            if !already_set {
                std::env::set_var(key, val);
                loaded += 1;
            }
        }
        println!("[ENV] {} dibaca ({} variabel baru diterapkan).", rel, loaded);
        return;
    }
}

fn format_bar_age(open_time: u64, now_ms: i64) -> String {
    let ts_ms = if open_time < 10_000_000_000 {
        (open_time as i64) * 1000
    } else {
        open_time as i64
    };
    let diff_s = ((now_ms - ts_ms) / 1000).max(0);
    if diff_s < 120 {
        format!("{}s", diff_s)
    } else if diff_s < 7200 {
        format!("{}m", diff_s / 60)
    } else {
        format!("{}h", diff_s / 3600)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    load_dotenv_if_present(&[".env", "../.env"]);

    let cfg = Config::from_file("config.toml").unwrap_or_else(|err| {
        eprintln!("[CONFIG] Menggunakan default ({})", err);
        Config::default()
    });

    // Peringatan jika masih memakai secret HMAC dev lokal
    let has_env_secret = std::env::var(&cfg.hmac_secret_env)
        .ok()
        .map_or(false, |v| !v.trim().is_empty());
    if !has_env_secret {
        eprintln!(
            "[SECURITY] ENV {} belum diset — memakai fallback dev lokal (atur lewat .env untuk produksi).",
            cfg.hmac_secret_env
        );
    }

    let state: Arc<MarketState> = Arc::new(MarketState::new());
    let mut crypto_count = 0usize;
    let mut equity_count = 0usize;
    let mut active_symbols: Vec<String> = Vec::new();

    for sym in &cfg.watchlist {
        let upper = sym.trim().to_ascii_uppercase();
        if is_binance_symbol(&upper) {
            state.insert(upper.clone(), SymbolEngine::new(upper.clone(), "binance", &cfg));
            crypto_count += 1;
            active_symbols.push(upper);
        } else if is_us_equity_symbol(&upper) {
            state.insert(upper.clone(), SymbolEngine::new(upper.clone(), "alpaca", &cfg));
            equity_count += 1;
            active_symbols.push(upper);
        }
    }

    println!(
        "[ENGINE] Memulai rust-market-engine Fase 4 ({} Kripto Binance, {} Saham AS Alpaca)...",
        crypto_count, equity_count
    );

    // Channel mpsc terpisah dari loop WebSocket untuk pengiriman webhook
    let (tx, rx) = mpsc::channel::<SignalPayload>(1024);
    let webhook_cfg = cfg.clone();
    let webhook_handle = tokio::spawn(async move {
        run_webhook_worker(rx, webhook_cfg).await;
    });

    // 1. Warm-up Binance
    let binance = BinanceFeedAdapter::new(cfg.clone());
    let binance_ready = if crypto_count > 0 {
        match binance.warm_up(&state).await {
            Ok(()) => true,
            Err(err) => {
                eprintln!("[BINANCE] Warm-up gagal: {}", err);
                false
            }
        }
    } else {
        false
    };

    // 2. Warm-up Alpaca IEX (non-fatal bila ISP memblokir atau ENV belum diisi)
    let alpaca_opt = if equity_count > 0 {
        match cfg.resolve_alpaca_credentials() {
            Some((key, secret)) => {
                let adapter = AlpacaFeedAdapter::new(cfg.clone(), key, secret);
                match adapter.warm_up(&state).await {
                    Ok(()) => Some(adapter),
                    Err(err) => {
                        eprintln!(
                            "[ALPACA] Warm-up gagal ({}) — melewati stream saham AS (Binance tetap berjalan).",
                            err
                        );
                        None
                    }
                }
            }
            None => {
                println!(
                    "[ALPACA] ENV {} / {} belum diset — stream saham AS dilewati (Binance tetap berjalan).",
                    cfg.alpaca_api_key_env, cfg.alpaca_api_secret_env
                );
                None
            }
        }
    } else {
        None
    };

    if !binance_ready && alpaca_opt.is_none() {
        return Err("Tidak ada feed pasar yang berhasil diinisialisasi (Binance & Alpaca gagal).".into());
    }

    // 3. Heartbeat monitor setiap 60 detik (observabilitas harga & kesegaran data)
    let hb_state = state.clone();
    let hb_symbols = active_symbols.clone();
    let heartbeat_handle = tokio::spawn(async move {
        let wib = FixedOffset::east_opt(7 * 3600).expect("offset WIB valid");
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let now_utc = Utc::now();
            let now_ms = now_utc.timestamp_millis();
            let stamp = now_utc.with_timezone(&wib).format("%H:%M:%S WIB");
            let mut parts: Vec<String> = Vec::with_capacity(hb_symbols.len());

            for sym in &hb_symbols {
                if let Some(eng) = hb_state.get(sym) {
                    if let Some(last) = eng.candles_15m.last() {
                        parts.push(format!(
                            "{}={:.2} ({}D/{}x15m, {})",
                            sym,
                            last.close,
                            eng.daily_closed.len(),
                            eng.candles_15m.len(),
                            format_bar_age(last.open_time, now_ms)
                        ));
                    } else {
                        parts.push(format!("{}=no-data", sym));
                    }
                }
            }
            println!("[HEARTBEAT {}] {}", stamp, parts.join(" | "));
        }
    });

    // 4. Jalankan stream Binance & Alpaca secara paralel
    let binance_state = state.clone();
    let binance_tx = tx.clone();
    let binance_handle = tokio::spawn(async move {
        if binance_ready {
            if let Err(err) = binance.run_stream(binance_state, binance_tx).await {
                eprintln!("[BINANCE] Stream berhenti: {}", err);
            }
        }
    });

    let alpaca_handle = tokio::spawn(async move {
        if let Some(alpaca) = alpaca_opt {
            if let Err(err) = alpaca.run_stream(state, tx).await {
                eprintln!("[ALPACA] Stream berhenti: {}", err);
            }
        }
    });

    // Pastikan seluruh Sender clone ter-drop saat shutdown
    tokio::signal::ctrl_c().await?;
    println!("\n[ENGINE] Menerima Ctrl+C, menghentikan stream & menguras antrean webhook...");
    heartbeat_handle.abort();
    binance_handle.abort();
    alpaca_handle.abort();
    let _ = binance_handle.await;
    let _ = alpaca_handle.await;
    let _ = tokio::time::timeout(Duration::from_secs(3), webhook_handle).await;
    println!("[ENGINE] Shutdown bersih selesai.");

    Ok(())
}