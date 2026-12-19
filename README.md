# Trading Saham US & Crypto - Real-Time Market Signal Engine

Engine pemantau pasar dan penghasil sinyal trading *real-time* untuk **saham AS** (via Alpaca) dan **kripto** (via Binance) yang mengirimkan notifikasi terverifikasi langsung ke **Telegram**.

> **Catatan:** Aplikasi ini adalah **mesin deteksi sinyal & alert**, bukan bot eksekusi order otomatis (*auto-trading*). Semua keputusan transaksi tetap berada di tangan pengguna.

---

## Arsitektur Sistem

Sistem memisahkan proses berkecepatan tinggi (**Rust**) dari lapisan keamanan webhook, analisis AI, dan notifikasi (**Python**):

```mermaid
flowchart LR
    B[Binance REST & WS\nBTCUSDT, ETHUSDT, SOLUSDT] --> R[rust-market-engine\nRust / Tokio]
    A[Alpaca Market Data v2 IEX\nNVDA, AAPL, TSLA, MSFT] --> R
    R -->|Skor < 4| SG[(signals_subgrade.jsonl)]
    R -->|Gagal Kirim| FB[(signals_fallback.jsonl)]
    R -->|POST /api/rt-signal\nHMAC-SHA256 + Timestamp| P[rt_bridge\nPython FastAPI / Uvicorn]
    P --> AI[AI Advisor]
    AI --> TG[Telegram Bot API]
    AI --> J[(data/signal_journal.json)]
```

---

## Fitur Utama

### `rust-market-engine` (Data Feed & Signal Engine)
- **Dual Market Feed:**
  - **Kripto (Binance):** `BTCUSDT`, `ETHUSDT`, `SOLUSDT` via stream `kline_15m` dan `kline_1d` (aktif 24/7; akhir pekan diberi label `WEEKEND SESSION`).
  - **Saham AS (Alpaca Market Data v2 IEX):** `NVDA`, `AAPL`, `TSLA`, `MSFT` via `bars` (`1Min`) dan `dailyBars`, dengan agregasi *real-time* `1Min -> 15m` (`BarAggregator15m`) serta pelacakan penutupan candle harian (`DailyBarTracker`).
- **Warm-up Historis Otomatis:** Memuat `90` candle harian tertutup (`1D`) dan `200` candle `15m` saat startup untuk seluruh 7 aset sebelum stream *real-time* berjalan.
- **Filter Sesi Pasar:** Penahanan otomatis sinyal *breakout* pada 15 menit pertama pembukaan sesi reguler saham AS (`21:30-21:45 WIB` saat EST / `20:30-20:45 WIB` saat EDT).
- **Analisis Teknikal & Penilaian Sinyal:** Evaluasi indikator teknikal berbasis Fibonacci retracement (mis. *golden pocket*), Moving Averages, dan RSI dengan pemisahan sinyal **Grade A** (skor >= 4/6 dikirim ke webhook) dan **sub-grade** (dicatat lokal).
- **Keandalan Koneksi WebSocket Alpaca:**
  - *Handshake* berurutan: kirim `auth` -> tunggu `ACK success: authenticated` -> baru kirim `subscribe`.
  - Penghentian *retry* otomatis untuk error kredensial permanen (`401`/`402`/`403`).
  - *Keepalive* WebSocket Ping setiap 30 detik untuk mendeteksi koneksi menggantung (*half-open socket*).
  - *Gap reconciliation* otomatis via REST saat terjadi *reconnect*.
- **Observability & Graceful Shutdown:**
  - Log `[HEARTBEAT]` setiap 60 detik berisi harga terakhir, ukuran window (`D/x15m`), dan umur bar dalam zona waktu WIB.
  - Auto-load `.env` / `../.env` tanpa menimpa environment variable OS yang sudah aktif.
  - Peringatan `[SECURITY]` jika `RT_WEBHOOK_SECRET` belum dikonfigurasi.
  - Penanganan `Ctrl + C` dengan pengurasan antrean webhook hingga 3 detik agar sinyal yang sedang diproses tidak hilang.
  - Cadangan lokal `signals_fallback.jsonl` bila server webhook Python sedang tidak aktif.

### `rt_bridge` (Webhook Receiver, Keamanan & Notifikasi)
- **FastAPI + Uvicorn:** Berjalan secara lokal di `http://127.0.0.1:8000` (port dapat diubah via `RT_BRIDGE_PORT`).
  - `GET /health` -> pemeriksaan status layanan (`idx-pulse-rt-bridge`).
  - `POST /api/rt-signal` -> validasi keamanan, balas `202 Accepted`, lalu proses di *background task*.
- **Keamanan Webhook Berlapis:**
  - Autentikasi tanda tangan **HMAC-SHA256** (`X-Signature-256`).
  - Proteksi *anti-replay* berbasis timestamp (`X-Timestamp`, toleransi `+-5 menit`).
  - Deduplikasi berbasis `event_id` agar sinyal ganda tidak dikirim ulang.
- **Notifikasi & Jurnal:**
  - Pemrosesan lanjutan melalui AI Advisor sebelum pengiriman pesan.
  - Pengiriman alert langsung ke HP/Desktop via **Telegram Bot API** (otomatis masuk mode `[TELEGRAM-DRYRUN]` jika token/chat ID belum diisi).
  - Penyimpanan riwayat sinyal yang telah diproses ke `data/signal_journal.json`.

---

## Struktur Proyek

```text
app-trading-US/
|-- rust-market-engine/
|   |-- Cargo.lock                  # Lockfile dependensi Rust
|   |-- Cargo.toml
|   |-- config.toml                 # Nama ENV & konfigurasi engine (tanpa API key asli)
|   |-- src/
|   |   |-- main.rs                 # Loader .env, heartbeat 60s WIB, graceful shutdown
|   |   |-- lib.rs                  # Entrypoint library rust-market-engine
|   |   |-- config.rs               # Parser konfigurasi & validasi ENV
|   |   |-- state.rs                # State pasar bersama (MarketState)
|   |   |-- engine/
|   |   |   |-- mod.rs              # Orkestrasi SymbolEngine
|   |   |   |-- events.rs           # Definisi SignalPayload & event sinyal
|   |   |   |-- fibonacci.rs        # Perhitungan Fibonacci retracement
|   |   |   |-- indicators.rs       # Indikator teknikal (MA, RSI, dll.)
|   |   |   |-- scorer.rs           # Penilaian & klasifikasi Grade sinyal
|   |   |   |-- structure.rs        # Analisis struktur harga
|   |   |   `-- window.rs           # Struktur Candle & window historis
|   |   |-- feed/
|   |   |   |-- mod.rs              # Trait MarketFeedAdapter
|   |   |   |-- alpaca.rs           # Adapter Alpaca IEX, BarAggregator15m, DailyBarTracker
|   |   |   `-- binance.rs          # Adapter Binance REST & WebSocket
|   |   `-- signal/
|   |       |-- mod.rs              # Entrypoint modul sinyal
|   |       |-- cooldown.rs         # Pengaturan cooldown sinyal
|   |       `-- webhook.rs          # Worker pengiriman webhook HMAC & fallback JSONL
|   `-- tests/
|       `-- replay_parity.rs        # 13 unit & replay parity test
|-- rt_bridge/
|   |-- __init__.py                 # Penanda package Python
|   |-- server.py                   # Endpoint /health dan /api/rt-signal (FastAPI)
|   |-- router.py                   # Routing handler webhook
|   |-- bridge.py                   # Orkestrasi AI Advisor, Telegram & jurnal
|   |-- journal.py                  # Pencatatan jurnal sinyal
|   |-- security.py                 # Verifikasi & signing HMAC-SHA256
|   `-- test_rt_webhook.py          # 5 unit test keamanan & webhook
|-- start_all.ps1                   # Skrip peluncur 1 klik (Python + Rust --release)
|-- smoke_test.ps1                  # Skrip uji end-to-end dengan sinyal bertanda tangan HMAC
|-- README.md                       # Dokumentasi proyek
|-- .env.example                    # Template environment variable (aman untuk Git)
`-- .gitignore                      # Memblokir .env, jurnal, log JSONL, dan target/
```

---

## Prasyarat

- **Windows** dengan **PowerShell** (skrip peluncuran dibuat untuk Windows PowerShell)
- **Rust & Cargo** (terbaru, untuk kompilasi profil `--release`)
- **Python 3.x** beserta dependensi bridge (`fastapi`, `uvicorn`, `httpx`, dan dependensi AI Advisor yang digunakan)
- **API Key Alpaca** (Market Data v2 - *Paper/Free IEX*)
- **Bot Telegram** (dibuat melalui `@BotFather`) + `chat_id` akun/grup tujuan
- *(Opsional)* **Cloudflare WARP** bila jaringan/ISP lokal mengalami kendala koneksi TLS atau pemblokiran ke `data.alpaca.markets`

---

## Konfigurasi (`.env`)

Salin `.env.example` menjadi `.env` di folder root proyek lalu isi nilainya. **Jangan pernah meng-upload file `.env` ke GitHub.**

| Variabel | Wajib | Keterangan |
| :--- | :---: | :--- |
| `APCA_API_KEY_ID` | Ya (saham AS) | API Key ID dari Alpaca |
| `APCA_API_SECRET_KEY` | Ya (saham AS) | API Secret Key dari Alpaca |
| `TELEGRAM_BOT_TOKEN` | Opsional* | Token bot dari `@BotFather` |
| `TELEGRAM_CHAT_ID` | Opsional* | ID chat tujuan (dari `getUpdates` atau `@userinfobot`) |
| `RT_WEBHOOK_SECRET` | Disarankan | Secret acak (mis. 64 hex) untuk tanda tangan HMAC antara Rust & Python |
| `RT_BRIDGE_PORT` | Opsional | Port lokal server Python (default `8000`) |

*\*Jika token/chat ID Telegram kosong, pipeline tetap berjalan dalam mode dry-run (`[TELEGRAM-DRYRUN]`).*

> **Catatan `config.toml`:** Nilai `alpaca_api_key_env` dan `alpaca_api_secret_env` berisi **nama** variabel environment, bukan nilai API key aslinya.

---

## Cara Menjalankan

### Opsi 1 - Peluncur 1 Klik (Disarankan)
Pastikan Cloudflare WARP sudah **Connected** (bila diperlukan ISP kamu), lalu jalankan dari folder root:

```powershell
.\start_all.ps1
```

Skrip ini akan secara otomatis:
1. Membaca file `.env` dan memeriksa status koneksi TLS ke Alpaca.
2. Menghentikan instance `rt_bridge.server` lama (jika ada).
3. Membuka jendela **Python Bridge** dan menunggu `/health` merespons `ok` (maks. 15 detik).
4. Membuka jendela **Rust Engine** dalam mode teroptimasi (`cargo run --release`).

### Opsi 2 - Manual (2 Terminal Terpisah)

**Terminal 1 (root proyek) - Python Bridge:**
```powershell
python -m rt_bridge.server
```

**Terminal 2 (subfolder `rust-market-engine`) - Rust Engine:**
```powershell
cd rust-market-engine
cargo run --release
```

---

## Pengujian & Verifikasi

### 1. Smoke Test End-to-End (Saat Layanan Aktif)
```powershell
.\smoke_test.ps1
```
Jika berhasil: `/health` mengembalikan `status: ok`, `POST /api/rt-signal` mengembalikan `202 Accepted`, pesan sinyal uji masuk ke Telegram, dan entri baru tercatat di `data/signal_journal.json` dengan `"telegram_sent": true`.

### 2. Unit & Parity Tests
```powershell
# Rust (13 test, termasuk parsing frame kontrol & error Alpaca WS)
cd rust-market-engine
cargo test
cd ..

# Python (5 test webhook & keamanan)
python -m unittest rt_bridge/test_rt_webhook.py -v
```

---

## File Log & Output Runtime (Diabaikan oleh Git)

| File | Fungsi |
| :--- | :--- |
| `data/signal_journal.json` | Riwayat sinyal Grade A yang telah diproses Python (beserta status kirim Telegram) |
| `rust-market-engine/signals_subgrade.jsonl` | Arsip lokal sinyal dengan skor di bawah ambang Grade A (`< 4`) |
| `rust-market-engine/signals_fallback.jsonl` | Penampung sinyal Grade A jika server webhook Python sempat mati |

---

## Keamanan

- Simpan seluruh API key, token Telegram, dan `RT_WEBHOOK_SECRET` hanya di `.env` atau *environment variable* OS (sudah diblokir di `.gitignore`).
- Jangan biarkan `RT_WEBHOOK_SECRET` kosong di lingkungan produksi agar tidak jatuh ke fallback pengembangan lokal.
- Disarankan menyimpan repositori dalam mode **Private** bila konfigurasi personal atau strategi trading ikut dikembangkan di dalamnya.

---

## Roadmap

- [x] Warm-up historis 90D/200x15m dan streaming real-time 7 aset (Binance + Alpaca IEX)
- [x] Handshake WebSocket Alpaca v2, keepalive Ping 30 detik, dan *gap reconciliation* REST
- [x] Webhook HMAC-SHA256, proteksi anti-replay (`+-5 menit`), dan deduplikasi `event_id`
- [x] Integrasi notifikasi Telegram Bot API & skrip operasional (`start_all.ps1`, `smoke_test.ps1`)
- [x] Heartbeat logging 60 detik (WIB), loader `.env`, dan *graceful shutdown*
- [ ] Validasi *live opening bell* sesi reguler saham AS
- [ ] Audit parity angka indikator *live* (Fibonacci, MA, RSI) terhadap perhitungan Python legacy (`structure_engine.py`)

---

## Disclaimer

Proyek ini dibuat untuk tujuan pembelajaran, riset rekayasa perangkat lunak, dan pemantauan data pasar. Sinyal yang dihasilkan bukan merupakan saran keuangan maupun rekomendasi beli/jual.