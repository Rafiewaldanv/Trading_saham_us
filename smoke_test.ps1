$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $Root

$envFile = Join-Path $Root ".env"
if (Test-Path -LiteralPath $envFile) {
    foreach ($rawLine in (Get-Content -LiteralPath $envFile)) {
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

$port = if ($env:RT_BRIDGE_PORT) { $env:RT_BRIDGE_PORT } else { "8000" }
$env:SMOKE_PORT = $port

python -c "
import json, os, time, uuid, warnings, httpx
warnings.filterwarnings('ignore')
from rt_bridge.security import get_webhook_secret, sign_webhook_request
from rt_bridge.test_rt_webhook import sample_signal_payload

port = os.environ['SMOKE_PORT']
base = f'http://127.0.0.1:{port}'
print('Health:', httpx.get(f'{base}/health', timeout=3).json())

payload = sample_signal_payload(event_id=str(uuid.uuid4()))
body = json.dumps(payload)
ts_ms = int(time.time() * 1000)
sig = sign_webhook_request(get_webhook_secret(), ts_ms, body)

r = httpx.post(
    f'{base}/api/rt-signal',
    content=body.encode(),
    headers={'Content-Type': 'application/json', 'X-Timestamp': str(ts_ms), 'X-Signature-256': sig},
    timeout=5,
)
print('POST /api/rt-signal:', r.status_code, r.json())
"