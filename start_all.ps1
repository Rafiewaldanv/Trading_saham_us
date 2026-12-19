$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $Root

function Import-DotEnv([string]$FilePath) {
    if (-not (Test-Path -LiteralPath $FilePath)) {
        throw "File .env tidak ditemukan di $FilePath"
    }
    foreach ($rawLine in (Get-Content -LiteralPath $FilePath)) {
        $line = $rawLine.TrimStart([char]0xFEFF).Trim()
        if ([string]::IsNullOrWhiteSpace($line) -or $line.StartsWith("#")) { continue }
        $idx = $line.IndexOf("=")
        if ($idx -lt 1) { continue }
        $k = $line.Substring(0, $idx).Trim()
        $v = $line.Substring($idx + 1).Trim().Trim('"').Trim("'")
        if (-not [string]::IsNullOrWhiteSpace($v)) {
            [Environment]::SetEnvironmentVariable($k, $v, "Process")
        }
    }
}

$envFile = Join-Path $Root ".env"
Import-DotEnv $envFile

$port = if ($env:RT_BRIDGE_PORT) { [int]$env:RT_BRIDGE_PORT } else { 8000 }
Write-Host "[START] Status ENV -> APCA=$([bool]$env:APCA_API_KEY_ID) | TG_TOKEN=$([bool]$env:TELEGRAM_BOT_TOKEN) | TG_CHAT=$([bool]$env:TELEGRAM_CHAT_ID) | HMAC=$([bool]$env:RT_WEBHOOK_SECRET) | PORT=$port"

# Hentikan instance lama khusus rt_bridge.server saja (aman untuk aplikasi lain)
$stopped = $false
Get-CimInstance Win32_Process -Filter "Name like 'python%'" |
    Where-Object { $_.CommandLine -match "rt_bridge\.server" } |
    ForEach-Object {
        Write-Host "[START] Menghentikan rt_bridge lama (PID $($_.ProcessId))..."
        Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
        $stopped = $true
    }
if ($stopped) { Start-Sleep -Milliseconds 500 }

# Cek status port
$busy = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
if ($busy) {
    throw "Port $port masih dipakai proses lain. Ubah RT_BRIDGE_PORT di .env & webhook_url di rust-market-engine/config.toml."
}

# Cek koneksi Alpaca cepat (hanya warning jika WARP mati)
if ($env:APCA_API_KEY_ID) {
    try {
        Invoke-WebRequest -Uri "https://data.alpaca.markets" -Method Head -TimeoutSec 4 -UseBasicParsing -ErrorAction Stop | Out-Null
    } catch {
        if ($_.Exception.Message -match "trust|certificate|SSL|TLS") {
            Write-Warning "Koneksi TLS ke data.alpaca.markets gagal - pastikan Cloudflare WARP dalam posisi Connected."
        }
    }
}

$escapedRoot = $Root.Replace("'", "''")
$escapedEnv  = $envFile.Replace("'", "''")

# 1. Buka window Python Webhook Receiver (load .env di child via EncodedCommand agar aman terhadap spasi & tanda kutip)
$pyCmd = @"
`$Host.UI.RawUI.WindowTitle = 'IDX-Pulse Python Bridge ($port)'
Set-Location -LiteralPath '$escapedRoot'
foreach (`$l in (Get-Content -LiteralPath '$escapedEnv')) {
    `$t = `$l.TrimStart([char]0xFEFF).Trim()
    if (-not `$t -or `$t.StartsWith('#')) { continue }
    `$i = `$t.IndexOf('='); if (`$i -lt 1) { continue }
    `$k = `$t.Substring(0, `$i).Trim(); `$v = `$t.Substring(`$i + 1).Trim().Trim('"').Trim("'")
    if (`$v) { [Environment]::SetEnvironmentVariable(`$k, `$v, 'Process') }
}
python -m rt_bridge.server
"@
$pyB64 = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($pyCmd))
Start-Process powershell.exe -ArgumentList "-NoExit", "-EncodedCommand", $pyB64

# 2. Tunggu endpoint /health siap (maks 15 detik)
$healthy = $false
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $h = Invoke-RestMethod "http://127.0.0.1:$port/health" -TimeoutSec 1
        if ($h.status -eq "ok") {
            $healthy = $true
            break
        }
    } catch {}
}
if (-not $healthy) {
    throw "Server Python tidak merespons di http://127.0.0.1:$port/health dalam 15 detik."
}
Write-Host "[START] Python bridge sehat di http://127.0.0.1:$port"

# 3. Buka window Rust Market Engine mode --release (membaca ../.env otomatis)
$rustDir = (Join-Path $Root "rust-market-engine").Replace("'", "''")
$rustCmd = @"
`$Host.UI.RawUI.WindowTitle = 'IDX-Pulse Rust Engine (release)'
Set-Location -LiteralPath '$rustDir'
cargo run --release
"@
$rustB64 = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($rustCmd))
Start-Process powershell.exe -ArgumentList "-NoExit", "-EncodedCommand", $rustB64

Write-Host "[START] Selesai! Kedua layanan berjalan di jendela PowerShell terpisah."