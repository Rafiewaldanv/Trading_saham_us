use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

use crate::engine::window::Candle;

/// Sumber ekstrem harga untuk perhitungan Auto-Fibonacci harian.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FiboSource {
    Wick,
    Body,
}

/// Level-level retracement dan ekstensi Auto-Fibonacci.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FiboLevels {
    pub high: f64,
    pub low: f64,
    pub lvl_382: f64,
    pub lvl_500: f64,
    pub lvl_618: f64,
    pub ext_1272: f64,
    pub ext_1618: f64,
}

impl FiboLevels {
    /// Mengecek apakah harga berada di dalam zona Golden Pocket (0.382 - 0.618).
    pub fn is_in_golden_pocket(&self, price: f64) -> bool {
        price >= self.lvl_618 && price <= self.lvl_382
    }

    /// Rentang harga swing (`high - low`).
    pub fn range(&self) -> f64 {
        self.high - self.low
    }
}

/// Menghitung level Auto-Fibonacci dari `period` candle harian (1D) yang sudah tertutup.
pub fn compute_fibo(
    daily_closed: &VecDeque<Candle>,
    period: usize,
    source: FiboSource,
) -> Option<FiboLevels> {
    if period == 0 || daily_closed.len() < period {
        return None;
    }

    let mut swing_high = f64::NEG_INFINITY;
    let mut swing_low = f64::INFINITY;

    for candle in daily_closed.iter().rev().take(period) {
        let (c_high, c_low) = match source {
            FiboSource::Wick => (candle.high, candle.low),
            FiboSource::Body => (
                candle.open.max(candle.close),
                candle.open.min(candle.close),
            ),
        };
        if c_high > swing_high {
            swing_high = c_high;
        }
        if c_low < swing_low {
            swing_low = c_low;
        }
    }

    let range = swing_high - swing_low;
    if !range.is_finite() || range <= 0.0 {
        return None;
    }

    Some(FiboLevels {
        high: swing_high,
        low: swing_low,
        lvl_382: swing_high - 0.382 * range,
        lvl_500: swing_high - 0.500 * range,
        lvl_618: swing_high - 0.618 * range,
        ext_1272: swing_high + 0.272 * range,
        ext_1618: swing_high + 0.618 * range,
    })
}
