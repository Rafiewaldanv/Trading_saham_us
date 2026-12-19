use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Peta cooldown per pasangan `(symbol, event_name)` untuk mencegah spam sinyal.
#[derive(Debug, Clone)]
pub struct CooldownMap {
    entries: HashMap<(String, &'static str), Instant>,
    cooldown_duration: Duration,
}

impl CooldownMap {
    pub fn new(cooldown_secs: u64) -> Self {
        Self {
            entries: HashMap::new(),
            cooldown_duration: Duration::from_secs(cooldown_secs),
        }
    }

    /// Mengembalikan `true` jika sinyal boleh dikirim (belum pernah fire atau sudah melewati durasi cooldown).
    pub fn try_fire(&mut self, symbol: &str, event: &'static str, now: Instant) -> bool {
        let key = (symbol.to_string(), event);
        if let Some(&last_fired) = self.entries.get(&key) {
            if now.duration_since(last_fired) < self.cooldown_duration {
                return false;
            }
        }
        self.entries.insert(key, now);
        true
    }
}
