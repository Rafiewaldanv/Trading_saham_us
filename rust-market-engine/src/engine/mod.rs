pub mod events;
pub mod fibonacci;
pub mod indicators;
pub mod scorer;
pub mod structure;
pub mod window;

use chrono::{Datelike, TimeZone, Timelike, Utc, Weekday};
use chrono_tz::America::New_York;
use std::time::Instant;
use uuid::Uuid;

use crate::config::Config;
use crate::engine::events::{MaSnapshot, SignalContext, SignalEvent, SignalPayload};
use crate::engine::fibonacci::{compute_fibo, FiboSource};
use crate::engine::indicators::{rsi_wilder, sma_close, volume_ratio};
use crate::engine::scorer::compute_confluence_score;
use crate::engine::structure::detect_structure;
use crate::engine::window::{Candle, CandleWindow};
use crate::signal::cooldown::CooldownMap;

/// Hasil evaluasi satu tick/candle 15m yang memisahkan sinyal Grade A (>= 4)
/// dari sinyal Sub-Grade (< 4) untuk jurnal lokal.
#[derive(Debug, Default, Clone)]
pub struct EvalBatch {
    pub grade_a: Vec<SignalPayload>,
    pub sub_grade: Vec<SignalPayload>,
}

/// Mesin state dan evaluasi indikator per simbol.
#[derive(Debug)]
pub struct SymbolEngine {
    pub symbol: String,
    pub exchange: String,
    pub daily_closed: CandleWindow,
    pub candles_15m: CandleWindow,
    pub fibo_source: FiboSource,
    pub ma_fast: usize,
    pub ma_mid: usize,
    pub ma_slow: usize,
    pub fibo_minor_period: usize,
    pub fibo_major_period: usize,
    pub volume_spike_threshold: f64,
    pub volume_sma_period: usize,
    pub rsi_period: usize,
    pub rsi_overbought: f64,
    pub min_confluence_score: u8,
    pub opening_bell_hold_mins: u64,
    pub cooldown: CooldownMap,
    pub sub_grade_cooldown: CooldownMap,
    pub was_inside_gp: bool,
    pub was_above_ext_1272: bool,
    pub prev_ma_bullish: Option<bool>,
    pub last_closed_1d_open_time: Option<u64>,
    pub last_closed_15m_open_time: Option<u64>,
}

impl SymbolEngine {
    pub fn new(symbol: impl Into<String>, exchange: impl Into<String>, cfg: &Config) -> Self {
        Self {
            symbol: symbol.into(),
            exchange: exchange.into(),
            daily_closed: CandleWindow::new(cfg.daily_window_size),
            candles_15m: CandleWindow::new(cfg.intraday_window_size),
            fibo_source: cfg.fibo_source,
            ma_fast: cfg.ma_fast,
            ma_mid: cfg.ma_mid,
            ma_slow: cfg.ma_slow,
            fibo_minor_period: cfg.fibo_minor_period,
            fibo_major_period: cfg.fibo_major_period,
            volume_spike_threshold: cfg.volume_spike_threshold,
            volume_sma_period: cfg.volume_sma_period,
            rsi_period: cfg.rsi_period,
            rsi_overbought: cfg.rsi_overbought,
            min_confluence_score: cfg.min_confluence_score,
            opening_bell_hold_mins: cfg.opening_bell_hold_mins,
            cooldown: CooldownMap::new(cfg.cooldown_secs),
            sub_grade_cooldown: CooldownMap::new(cfg.cooldown_secs),
            was_inside_gp: false,
            was_above_ext_1272: false,
            prev_ma_bullish: None,
            last_closed_1d_open_time: None,
            last_closed_15m_open_time: None,
        }
    }

    /// Memproses candle harian (1D). Hanya menyimpan candle yang sudah tertutup (`is_closed == true`)
    /// agar level Auto-Fibonacci tidak bergeser intraday.
    pub fn on_1d_kline(&mut self, candle: Candle, is_closed: bool) {
        if is_closed {
            self.daily_closed.upsert(candle);
            self.last_closed_1d_open_time = Some(
                self.last_closed_1d_open_time
                    .map_or(candle.open_time, |prev| prev.max(candle.open_time)),
            );
        }
    }

    /// Mengisi histori awal atau menambal gap candle 15m dari REST tanpa memicu sinyal historis,
    /// sekaligus menyelaraskan state edge-trigger (`was_inside_gp`, `prev_ma_bullish`).
    pub fn warm_up_15m(&mut self, candles: &[(Candle, bool)]) {
        for &(candle, is_closed) in candles {
            self.candles_15m.upsert(candle);
            if is_closed {
                self.last_closed_15m_open_time = Some(
                    self.last_closed_15m_open_time
                        .map_or(candle.open_time, |prev| prev.max(candle.open_time)),
                );
            }
        }

        let fibo_minor = compute_fibo(
            self.daily_closed.as_deque(),
            self.fibo_minor_period,
            self.fibo_source,
        );
        let fibo_major = compute_fibo(
            self.daily_closed.as_deque(),
            self.fibo_major_period,
            self.fibo_source,
        );

        if let Some(last) = self.candles_15m.last() {
            let in_gp_minor = fibo_minor.map_or(false, |f| f.is_in_golden_pocket(last.close));
            let in_gp_major = fibo_major.map_or(false, |f| f.is_in_golden_pocket(last.close));
            self.was_inside_gp = in_gp_minor || in_gp_major;
            self.was_above_ext_1272 = fibo_minor.map_or(false, |f| last.close >= f.ext_1272);
        }

        let is_last_closed = candles.last().map_or(true, |&(_, closed)| closed);
        let skip_forming = !is_last_closed;
        let deque_15m = self.candles_15m.as_deque();
        if let (Some(fast), Some(mid)) = (
            sma_close(deque_15m, self.ma_fast, skip_forming),
            sma_close(deque_15m, self.ma_mid, skip_forming),
        ) {
            self.prev_ma_bullish = Some(fast > mid);
        }
    }

    /// Memproses tick/candle 15m dan mengembalikan sinyal Grade A yang lolos filter.
    pub fn on_15m_kline(&mut self, candle: Candle, is_closed: bool) -> Vec<SignalPayload> {
        self.on_15m_kline_detailed_at(candle, is_closed, Instant::now())
            .grade_a
    }

    /// Varian deterministik dengan `now: Instant` yang mengembalikan sinyal Grade A.
    pub fn on_15m_kline_at(
        &mut self,
        candle: Candle,
        is_closed: bool,
        now: Instant,
    ) -> Vec<SignalPayload> {
        self.on_15m_kline_detailed_at(candle, is_closed, now)
            .grade_a
    }

    /// Evaluasi lengkap 15m yang memisahkan sinyal Grade A (untuk webhook) dan Sub-Grade (untuk JSONL lokal).
    pub fn on_15m_kline_detailed(&mut self, candle: Candle, is_closed: bool) -> EvalBatch {
        self.on_15m_kline_detailed_at(candle, is_closed, Instant::now())
    }

    /// Varian deterministik lengkap dengan parameter `now: Instant`.
    pub fn on_15m_kline_detailed_at(
        &mut self,
        candle: Candle,
        is_closed: bool,
        now: Instant,
    ) -> EvalBatch {
        // 1. Upsert candle ke sliding window 15m secara idempoten
        self.candles_15m.upsert(candle);
        if is_closed {
            self.last_closed_15m_open_time = Some(
                self.last_closed_15m_open_time
                    .map_or(candle.open_time, |prev| prev.max(candle.open_time)),
            );
        }

        // 2. Hitung level Auto-Fibo dari window 1D tertutup
        let fibo_minor = compute_fibo(
            self.daily_closed.as_deque(),
            self.fibo_minor_period,
            self.fibo_source,
        );
        let fibo_major = compute_fibo(
            self.daily_closed.as_deque(),
            self.fibo_major_period,
            self.fibo_source,
        );

        // 3. Hitung indikator 15m (skip candle terakhir jika masih forming)
        let skip_forming = !is_closed;
        let deque_15m = self.candles_15m.as_deque();
        let ma10 = sma_close(deque_15m, self.ma_fast, skip_forming);
        let ma20 = sma_close(deque_15m, self.ma_mid, skip_forming);
        let ma50 = sma_close(deque_15m, self.ma_slow, skip_forming);
        let rsi14 = rsi_wilder(deque_15m, self.rsi_period, skip_forming);
        let vol_ratio = volume_ratio(deque_15m, self.volume_sma_period, candle.volume, true);

        // 4. Evaluasi struktur harga & invalidasi (wajib closed candle untuk lower_low)
        let structure = fibo_minor.map(|f| detect_structure(deque_15m, is_closed, f.low));

        // 5. Deteksi kandidat event dengan aturan anti-false-breakdown
        let mut candidates: Vec<SignalEvent> = Vec::new();

        // 5a. Edge-trigger Golden Pocket (outside -> inside zona 0.382-0.618)
        let in_gp_minor = fibo_minor.map_or(false, |f| f.is_in_golden_pocket(candle.close));
        let in_gp_major = fibo_major.map_or(false, |f| f.is_in_golden_pocket(candle.close));
        let in_golden_pocket = in_gp_minor || in_gp_major;

        if in_golden_pocket && !self.was_inside_gp {
            candidates.push(SignalEvent::FiboBounceGoldenPocket);
        }
        self.was_inside_gp = in_golden_pocket;

        // 5b. Volume Spike (diizinkan intra-candle)
        let vol_spike = vol_ratio.map_or(false, |r| r >= self.volume_spike_threshold);
        if vol_spike {
            candidates.push(SignalEvent::VolumeSpike);
        }

        // 5c. Fibo Extension 1.272 Hit (edge-trigger menembus ke atas)
        let above_ext_1272 = fibo_minor.map_or(false, |f| candle.close >= f.ext_1272);
        if above_ext_1272 && !self.was_above_ext_1272 {
            candidates.push(SignalEvent::FibExt1272Hit);
        }
        self.was_above_ext_1272 = above_ext_1272;

        // 5d. Event yang HANYA boleh dievaluasi saat candle CLOSED (`is_closed == true`)
        if is_closed {
            if structure.map_or(false, |s| s.lower_low) {
                candidates.push(SignalEvent::FiboInvalidateLowerLow);
            }

            if let (Some(fast), Some(mid)) = (ma10, ma20) {
                let curr_bullish = fast > mid;
                if let Some(prev_bullish) = self.prev_ma_bullish {
                    if !prev_bullish && curr_bullish {
                        candidates.push(SignalEvent::MaCrossGolden);
                    } else if prev_bullish && !curr_bullish {
                        candidates.push(SignalEvent::MaCrossDeath);
                    }
                }
                self.prev_ma_bullish = Some(curr_bullish);
            }
        }

        if candidates.is_empty() {
            return EvalBatch::default();
        }

        // 6. Hitung Confluence Score (0–6)
        let above_ma50 = ma50.map_or(false, |m50| candle.close > m50);
        let rsi_healthy = rsi14.map_or(false, |r| r < self.rsi_overbought);
        let confluence_score =
            compute_confluence_score(in_golden_pocket, vol_spike, above_ma50, rsi_healthy);

        // 7. Filter Sesi (Opening Bell Saham AS) + Grade A vs Sub-Grade + Cooldown 300 detik
        let is_weekend = self.is_crypto_weekend(candle.open_time);
        let hold_us_breakout = self.is_us_opening_bell_hold(candle.open_time);

        let context = SignalContext {
            fibo_range: fibo_minor.map(|f| f.range()),
            fibo_source: self.fibo_source,
            fibo_high: fibo_minor.map(|f| f.high),
            fibo_low: fibo_minor.map(|f| f.low),
            fibo_levels: fibo_minor,
            fibo_major_levels: fibo_major,
            ma: MaSnapshot { ma10, ma20, ma50 },
            rsi14,
            vol_ratio,
            structure,
            is_weekend_session: is_weekend,
        };

        let mut batch = EvalBatch::default();
        for event in candidates {
            // Saham AS (Alpaca): tahan sinyal breakout pada 15 menit pertama setelah opening bell
            if hold_us_breakout && event.is_breakout() {
                continue;
            }

            let is_grade_a =
                event.is_invalidation_or_risk() || confluence_score.total >= self.min_confluence_score;

            if is_grade_a {
                if !self.cooldown.try_fire(&self.symbol, event.as_str(), now) {
                    continue;
                }
                batch.grade_a.push(SignalPayload {
                    event_id: Uuid::new_v4().to_string(),
                    event_type: event,
                    symbol: self.symbol.clone(),
                    exchange: self.exchange.clone(),
                    tf: "15m".to_string(),
                    ts: candle.open_time,
                    price: candle.close,
                    context: context.clone(),
                    confluence_score: confluence_score.clone(),
                    candle,
                });
            } else {
                if !self
                    .sub_grade_cooldown
                    .try_fire(&self.symbol, event.as_str(), now)
                {
                    continue;
                }
                batch.sub_grade.push(SignalPayload {
                    event_id: Uuid::new_v4().to_string(),
                    event_type: event,
                    symbol: self.symbol.clone(),
                    exchange: self.exchange.clone(),
                    tf: "15m".to_string(),
                    ts: candle.open_time,
                    price: candle.close,
                    context: context.clone(),
                    confluence_score: confluence_score.clone(),
                    candle,
                });
            }
        }

        batch
    }

    /// Menandai sesi akhir pekan (Sabtu/Minggu UTC) untuk pasar kripto 24/7.
    fn is_crypto_weekend(&self, open_time: u64) -> bool {
        if !self.exchange.eq_ignore_ascii_case("binance") {
            return false;
        }
        let millis = normalize_epoch_ms(open_time);
        if let Some(dt) = Utc.timestamp_millis_opt(millis).single() {
            matches!(dt.weekday(), Weekday::Sat | Weekday::Sun)
        } else {
            false
        }
    }

    /// Mengecek apakah timestamp berada pada 15 menit pertama setelah US opening bell
    /// (09:30–09:45 America/New_York, setara 21:30–21:45 WIB saat EST / 20:30–20:45 WIB saat EDT).
    pub fn is_us_opening_bell_hold(&self, open_time: u64) -> bool {
        if !self.exchange.eq_ignore_ascii_case("alpaca") || self.opening_bell_hold_mins == 0 {
            return false;
        }
        let millis = normalize_epoch_ms(open_time);
        let Some(utc_dt) = Utc.timestamp_millis_opt(millis).single() else {
            return false;
        };
        let et_dt = utc_dt.with_timezone(&New_York);
        if matches!(et_dt.weekday(), Weekday::Sat | Weekday::Sun) {
            return false;
        }
        let mins_since_midnight = (et_dt.hour() as u64) * 60 + (et_dt.minute() as u64);
        let open_mins = 9 * 60 + 30; // 09:30 ET
        mins_since_midnight >= open_mins && mins_since_midnight < open_mins + self.opening_bell_hold_mins
    }
}

fn normalize_epoch_ms(ts: u64) -> i64 {
    if ts < 10_000_000_000 {
        (ts as i64) * 1000
    } else {
        ts as i64
    }
}
