pub mod alpaca;
pub mod binance;

use std::error::Error;
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::engine::events::SignalPayload;
use crate::state::MarketState;

/// Kontrak adapter sumber data pasar (Binance WS di Fase 2, Alpaca IEX di Fase 4).
#[allow(async_fn_in_trait)]
pub trait MarketFeedAdapter: Send + Sync {
    /// Warm-up histori awal (90 candle 1D tertutup + 200 candle 15m) sebelum membuka stream real-time.
    async fn warm_up(&self, state: &MarketState) -> Result<(), Box<dyn Error + Send + Sync>>;

    /// Menjalankan loop real-time ingestion dan meneruskan sinyal Grade A ke channel webhook.
    async fn run_stream(
        &self,
        state: Arc<MarketState>,
        tx: mpsc::Sender<SignalPayload>,
    ) -> Result<(), Box<dyn Error + Send + Sync>>;
}
