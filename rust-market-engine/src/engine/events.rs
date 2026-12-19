use serde::{Deserialize, Serialize};

use crate::engine::fibonacci::{FiboLevels, FiboSource};
use crate::engine::scorer::ConfluenceScore;
use crate::engine::structure::StructureState;
use crate::engine::window::Candle;

/// Jenis sinyal teknikal yang dihasilkan oleh mesin evaluasi.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalEvent {
    VolumeSpike,
    FiboBounceGoldenPocket,
    FiboInvalidateLowerLow,
    FibExt1272Hit,
    MaCrossGolden,
    MaCrossDeath,
}

impl SignalEvent {
    pub fn as_str(&self) -> &'static str {
        match self {
            SignalEvent::VolumeSpike => "volume_spike",
            SignalEvent::FiboBounceGoldenPocket => "fibo_bounce_golden_pocket",
            SignalEvent::FiboInvalidateLowerLow => "fibo_invalidate_lower_low",
            SignalEvent::FibExt1272Hit => "fib_ext_1272_hit",
            SignalEvent::MaCrossGolden => "ma_cross_golden",
            SignalEvent::MaCrossDeath => "ma_cross_death",
        }
    }

    /// Menentukan apakah sinyal bersifat structural invalidation / bearish warning
    /// yang harus tetap diteruskan meski setup bullish tidak terpenuhi.
    pub fn is_invalidation_or_risk(&self) -> bool {
        matches!(self, SignalEvent::FiboInvalidateLowerLow)
    }

    /// Menentukan apakah sinyal termasuk kategori breakout yang wajib ditahan
    /// pada 15 menit pertama setelah US opening bell (09:30-09:45 ET / 21:30-21:45 WIB).
    pub fn is_breakout(&self) -> bool {
        matches!(
            self,
            SignalEvent::FibExt1272Hit | SignalEvent::VolumeSpike | SignalEvent::MaCrossGolden
        )
    }
}

/// Snapshot nilai Moving Average pada timeframe evaluasi.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct MaSnapshot {
    pub ma10: Option<f64>,
    pub ma20: Option<f64>,
    pub ma50: Option<f64>,
}

/// Konteks lengkap indikator & struktur pasar saat sinyal terpicu.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalContext {
    pub fibo_range: Option<f64>,
    pub fibo_source: FiboSource,
    pub fibo_high: Option<f64>,
    pub fibo_low: Option<f64>,
    pub fibo_levels: Option<FiboLevels>,
    pub fibo_major_levels: Option<FiboLevels>,
    pub ma: MaSnapshot,
    pub rsi14: Option<f64>,
    pub vol_ratio: Option<f64>,
    pub structure: Option<StructureState>,
    pub is_weekend_session: bool,
}

/// Payload JSON yang dikirim ke endpoint Python `/api/rt-signal`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalPayload {
    pub event_id: String,
    pub event_type: SignalEvent,
    pub symbol: String,
    pub exchange: String,
    pub tf: String,
    pub ts: u64,
    pub price: f64,
    pub context: SignalContext,
    pub confluence_score: ConfluenceScore,
    pub candle: Candle,
}
