use dashmap::DashMap;

use crate::engine::SymbolEngine;

/// Shared state engine per simbol.
/// Pada Fase 2 akan dibungkus dengan `Arc<MarketState>` untuk berbagi lintas task tokio.
pub type MarketState = DashMap<String, SymbolEngine>;
