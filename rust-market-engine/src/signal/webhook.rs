use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::Duration;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::config::Config;
use crate::engine::events::SignalPayload;

type HmacSha256 = Hmac<Sha256>;

pub const HEADER_SIGNATURE: &str = "X-Signature-256";
pub const HEADER_TIMESTAMP: &str = "X-Timestamp";
/// Toleransi anti-replay ±5 menit (300.000 ms).
pub const ANTI_REPLAY_WINDOW_MS: i64 = 300_000;

/// Catatan sinyal yang gagal terkirim setelah seluruh percobaan retry habis.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FallbackRecord {
    pub failed_at_ms: i64,
    pub attempts: usize,
    pub last_error: String,
    pub payload: SignalPayload,
}

/// Menghitung tanda tangan HMAC-SHA256 dalam format hex murni.
pub fn sign_payload_hmac(secret: &str, message: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC menerima panjang kunci apa pun");
    mac.update(message);
    hex::encode(mac.finalize().into_bytes())
}

/// Menghasilkan nilai header `X-Signature-256` (`sha256=<hex>`) atas string `"{ts}.{body}"`.
pub fn sign_webhook_request(secret: &str, timestamp_ms: i64, body: &str) -> String {
    let signed_input = format!("{}.{}", timestamp_ms, body);
    let hex_sig = sign_payload_hmac(secret, signed_input.as_bytes());
    format!("sha256={}", hex_sig)
}

/// Memverifikasi header `X-Signature-256` serta jendela waktu anti-replay ±5 menit.
pub fn verify_webhook_signature(
    secret: &str,
    timestamp_ms: i64,
    body: &str,
    signature_header: &str,
    now_ms: i64,
) -> bool {
    if (now_ms - timestamp_ms).abs() > ANTI_REPLAY_WINDOW_MS {
        return false;
    }
    let Some(hex_part) = signature_header.strip_prefix("sha256=") else {
        return false;
    };
    let Ok(sig_bytes) = hex::decode(hex_part) else {
        return false;
    };

    let signed_input = format!("{}.{}", timestamp_ms, body);
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC menerima panjang kunci apa pun");
    mac.update(signed_input.as_bytes());
    mac.verify_slice(&sig_bytes).is_ok()
}

/// Menambahkan satu baris JSON ke file `.jsonl` secara asinkron (append-only).
pub async fn append_jsonl<T: Serialize>(path: &str, record: &T) -> std::io::Result<()> {
    let mut line = serde_json::to_string(record)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    line.push('\n');

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    file.write_all(line.as_bytes()).await?;
    file.flush().await?;
    Ok(())
}

/// Mengirim satu payload webhook dengan retry exponential backoff.
/// Jika semua percobaan gagal, menyimpan payload ke `fallback_path` (`signals_fallback.jsonl`).
pub async fn dispatch_with_retry(
    client: &Client,
    webhook_url: &str,
    secret: &str,
    max_retries: usize,
    fallback_path: &str,
    payload: &SignalPayload,
) -> Result<(), String> {
    let body = serde_json::to_string(payload)
        .map_err(|e| format!("Gagal serialisasi JSON payload: {}", e))?;

    let total_attempts = 1 + max_retries;
    let mut last_error = String::new();

    for attempt in 1..=total_attempts {
        let ts_ms = Utc::now().timestamp_millis();
        let signature = sign_webhook_request(secret, ts_ms, &body);

        let resp = client
            .post(webhook_url)
            .header("Content-Type", "application/json")
            .header(HEADER_TIMESTAMP, ts_ms.to_string())
            .header(HEADER_SIGNATURE, signature)
            .body(body.clone())
            .send()
            .await;

        match resp {
            Ok(r) if r.status().is_success() => {
                return Ok(());
            }
            Ok(r) => {
                last_error = format!("HTTP status {}", r.status());
            }
            Err(e) => {
                last_error = format!("Request error: {}", e);
            }
        }

        if attempt < total_attempts {
            // Exponential backoff: 500ms, 1000ms, 2000ms, ...
            let backoff_ms = 500u64.saturating_mul(1u64 << (attempt - 1));
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        }
    }

    let fallback = FallbackRecord {
        failed_at_ms: Utc::now().timestamp_millis(),
        attempts: total_attempts,
        last_error: last_error.clone(),
        payload: payload.clone(),
    };
    if let Err(io_err) = append_jsonl(fallback_path, &fallback).await {
        eprintln!(
            "[WEBHOOK] Gagal menulis fallback JSONL ke {}: {}",
            fallback_path, io_err
        );
    }

    Err(format!(
        "Webhook gagal setelah {} percobaan ({}), tersimpan di {}",
        total_attempts, last_error, fallback_path
    ))
}

/// Background worker yang membaca antrean `mpsc::Receiver<SignalPayload>` di luar loop WebSocket.
pub async fn run_webhook_worker(mut rx: mpsc::Receiver<SignalPayload>, cfg: Config) {
    let client = Client::builder()
        .timeout(Duration::from_millis(cfg.webhook_timeout_ms))
        .build()
        .expect("Gagal menginisialisasi HTTP client");
    let secret = cfg.resolve_hmac_secret();

    while let Some(payload) = rx.recv().await {
        match dispatch_with_retry(
            &client,
            &cfg.webhook_url,
            &secret,
            cfg.webhook_max_retries,
            &cfg.fallback_jsonl_path,
            &payload,
        )
        .await
        {
            Ok(()) => {
                println!(
                    "[WEBHOOK] Sent {} {} (score={}/6, price={})",
                    payload.symbol,
                    payload.event_type.as_str(),
                    payload.confluence_score.total,
                    payload.price
                );
            }
            Err(err_msg) => {
                eprintln!(
                    "[WEBHOOK] Fallback {} {}: {}",
                    payload.symbol,
                    payload.event_type.as_str(),
                    err_msg
                );
            }
        }
    }
}
