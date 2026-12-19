use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Representasi satu bar OHLCV.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub open_time: u64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// Sliding window candle dengan kapasitas tetap dan upsert idempoten berbasis `open_time`.
#[derive(Debug, Clone)]
pub struct CandleWindow {
    candles: VecDeque<Candle>,
    max_len: usize,
}

impl CandleWindow {
    pub fn new(max_len: usize) -> Self {
        Self {
            candles: VecDeque::with_capacity(max_len),
            max_len,
        }
    }

    /// Menyisipkan candle baru secara idempoten:
    /// - Jika `open_time` sama dengan candle terakhir (atau ada di window), update in-place.
    /// - Jika `open_time` lebih baru, append ke belakang dan buang elemen terlama bila penuh.
    /// - Jika `open_time` lebih tua dari elemen terakhir dan tidak ada di window, abaikan (anti out-of-order).
    pub fn upsert(&mut self, candle: Candle) {
        if self.max_len == 0 {
            return;
        }

        if let Some(last) = self.candles.back_mut() {
            if last.open_time == candle.open_time {
                *last = candle;
                return;
            }
            if candle.open_time < last.open_time {
                if let Some(existing) = self
                    .candles
                    .iter_mut()
                    .rev()
                    .find(|c| c.open_time == candle.open_time)
                {
                    *existing = candle;
                }
                return;
            }
        }

        if self.candles.len() == self.max_len {
            self.candles.pop_front();
        }
        self.candles.push_back(candle);
    }

    pub fn last(&self) -> Option<&Candle> {
        self.candles.back()
    }

    pub fn len(&self) -> usize {
        self.candles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.candles.is_empty()
    }

    pub fn last_open_time(&self) -> Option<u64> {
        self.candles.back().map(|c| c.open_time)
    }

    pub fn as_deque(&self) -> &VecDeque<Candle> {
        &self.candles
    }
}
