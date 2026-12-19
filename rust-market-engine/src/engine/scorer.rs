use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};

/// Hasil perhitungan Confluence Score (skala 0–6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfluenceScore {
    pub total: u8,
    pub breakdown: Vec<(&'static str, u8)>,
}

impl<'de> Deserialize<'de> for ConfluenceScore {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawScore {
            total: u8,
            breakdown: Vec<(String, u8)>,
        }

        let raw = RawScore::deserialize(deserializer)?;
        let breakdown = raw
            .breakdown
            .into_iter()
            .map(|(k, v)| {
                let static_key: &'static str = match k.as_str() {
                    "golden_pocket" => "golden_pocket",
                    "volume_spike" => "volume_spike",
                    "above_ma50" => "above_ma50",
                    "rsi_healthy" => "rsi_healthy",
                    _ => "unknown",
                };
                (static_key, v)
            })
            .collect();

        if raw.total > 6 {
            return Err(de::Error::custom("confluence score tidak boleh melebihi 6"));
        }

        Ok(ConfluenceScore {
            total: raw.total,
            breakdown,
        })
    }
}

impl ConfluenceScore {
    /// Sinyal Grade A memiliki skor minimal 4 dari 6.
    pub fn is_grade_a(&self) -> bool {
        self.total >= 4
    }
}

/// Menghitung Confluence Score (0–6) berdasarkan 4 kriteria konfirmasi teknikal:
/// - Harga di Golden Pocket 1D (25D atau 90D) : +2
/// - Volume Spike >= threshold SMA20 volume  : +2
/// - Harga di atas MA50 15m                  : +1
/// - RSI14 sehat (< overbought, mis. < 65)   : +1
pub fn compute_confluence_score(
    in_golden_pocket: bool,
    vol_spike: bool,
    above_ma50: bool,
    rsi_healthy: bool,
) -> ConfluenceScore {
    let mut total: u8 = 0;
    let mut breakdown = Vec::with_capacity(4);

    if in_golden_pocket {
        total += 2;
        breakdown.push(("golden_pocket", 2));
    }
    if vol_spike {
        total += 2;
        breakdown.push(("volume_spike", 2));
    }
    if above_ma50 {
        total += 1;
        breakdown.push(("above_ma50", 1));
    }
    if rsi_healthy {
        total += 1;
        breakdown.push(("rsi_healthy", 1));
    }

    ConfluenceScore { total, breakdown }
}
