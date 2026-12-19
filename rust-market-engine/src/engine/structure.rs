use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

use crate::engine::window::Candle;

/// Status struktur harga terhadap swing low Fibonacci dan struktur 15m.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StructureState {
    pub higher_low: bool,
    pub lower_low: bool,
    pub invalid_below: f64,
}

/// Mengevaluasi struktur harga 15m terhadap `fibo_low`.
/// Aturan anti-false-breakdown:
/// `lower_low` HANYA bernilai `true` jika candle CLOSED terakhir ditutup di bawah `fibo_low`.
pub fn detect_structure(
    candles_15m: &VecDeque<Candle>,
    is_last_closed: bool,
    fibo_low: f64,
) -> StructureState {
    let closed_len = if is_last_closed {
        candles_15m.len()
    } else {
        candles_15m.len().saturating_sub(1)
    };

    let last_closed = if closed_len > 0 {
        candles_15m.get(closed_len - 1)
    } else {
        None
    };

    // Invalidasi wajib berdasarkan candle CLOSED terakhir
    let lower_low = last_closed.map_or(false, |c| c.close < fibo_low);

    // Deteksi higher_low dengan membandingkan swing low 5 candle tertutup terbaru vs 5 candle sebelumnya
    let higher_low = if !lower_low && closed_len >= 6 {
        let recent_window = 5.min(closed_len / 2);
        let recent_start = closed_len - recent_window;
        let prev_start = recent_start.saturating_sub(recent_window);

        let prev_min = candles_15m
            .iter()
            .skip(prev_start)
            .take(recent_start - prev_start)
            .map(|c| c.low)
            .fold(f64::INFINITY, f64::min);

        let recent_min = candles_15m
            .iter()
            .skip(recent_start)
            .take(recent_window)
            .map(|c| c.low)
            .fold(f64::INFINITY, f64::min);

        recent_min > prev_min
    } else {
        false
    };

    StructureState {
        higher_low,
        lower_low,
        invalid_below: fibo_low,
    }
}
