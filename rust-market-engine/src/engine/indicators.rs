use std::collections::VecDeque;

use crate::engine::window::Candle;

/// Menghitung Simple Moving Average (SMA) dari harga `close`.
/// Jika `skip_last == true`, candle terakhir (yang masih forming) diabaikan.
pub fn sma_close(candles: &VecDeque<Candle>, period: usize, skip_last: bool) -> Option<f64> {
    if period == 0 {
        return None;
    }
    let effective_len = if skip_last {
        candles.len().saturating_sub(1)
    } else {
        candles.len()
    };
    if effective_len < period {
        return None;
    }

    let sum: f64 = candles
        .iter()
        .take(effective_len)
        .rev()
        .take(period)
        .map(|c| c.close)
        .sum();
    Some(sum / period as f64)
}

/// Menghitung Simple Moving Average (SMA) dari `volume`.
/// Jika `skip_last == true`, candle terakhir diabaikan agar baseline volume murni dari candle tertutup.
pub fn sma_volume(candles: &VecDeque<Candle>, period: usize, skip_last: bool) -> Option<f64> {
    if period == 0 {
        return None;
    }
    let effective_len = if skip_last {
        candles.len().saturating_sub(1)
    } else {
        candles.len()
    };
    if effective_len < period {
        return None;
    }

    let sum: f64 = candles
        .iter()
        .take(effective_len)
        .rev()
        .take(period)
        .map(|c| c.volume)
        .sum();
    Some(sum / period as f64)
}

/// Menghitung rasio volume saat ini terhadap SMA20 volume candle tertutup sebelumnya.
pub fn volume_ratio(
    candles: &VecDeque<Candle>,
    period: usize,
    current_volume: f64,
    skip_last: bool,
) -> Option<f64> {
    let avg_vol = sma_volume(candles, period, skip_last)?;
    if avg_vol <= 0.0 {
        return None;
    }
    Some(current_volume / avg_vol)
}

/// Menghitung RSI dengan metode Wilder Smoothing (SMMA), identik dengan standar `technical.py`.
/// Membutuhkan minimal `period + 1` candle efektif (untuk membentuk `period` delta perubahan harga).
pub fn rsi_wilder(candles: &VecDeque<Candle>, period: usize, skip_last: bool) -> Option<f64> {
    if period == 0 {
        return None;
    }
    let effective_len = if skip_last {
        candles.len().saturating_sub(1)
    } else {
        candles.len()
    };
    if effective_len < period + 1 {
        return None;
    }

    // Inisialisasi rata-rata gain/loss pertama menggunakan SMA dari `period` delta awal
    let mut initial_gain = 0.0;
    let mut initial_loss = 0.0;
    for i in 1..=period {
        let delta = candles[i].close - candles[i - 1].close;
        if delta > 0.0 {
            initial_gain += delta;
        } else {
            initial_loss += -delta;
        }
    }

    let p = period as f64;
    let mut avg_gain = initial_gain / p;
    let mut avg_loss = initial_loss / p;

    // Wilder smoothing (SMMA) untuk sisa candle hingga effective_len - 1
    for i in (period + 1)..effective_len {
        let delta = candles[i].close - candles[i - 1].close;
        let (gain, loss) = if delta > 0.0 {
            (delta, 0.0)
        } else {
            (0.0, -delta)
        };
        avg_gain = (avg_gain * (p - 1.0) + gain) / p;
        avg_loss = (avg_loss * (p - 1.0) + loss) / p;
    }

    if avg_loss == 0.0 {
        if avg_gain == 0.0 {
            return Some(50.0);
        }
        return Some(100.0);
    }

    let rs = avg_gain / avg_loss;
    Some(100.0 - (100.0 / (1.0 + rs)))
}
