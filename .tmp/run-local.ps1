$ErrorActionPreference = "Continue"
$env:MINERU_CACHE_DIR = "E:\Model\mineru_models"
$mineru = "D:\mineru-env\Scripts\mineru.exe"
$ws = "D:\AIcode\deepseek_harness\dsh-interview"
$img = Join-Path $ws ".tmp\shuffle-img"
$out = Join-Path $ws ".tmp\local"
New-Item -ItemType Directory -Force -Path $out | Out-Null

Write-Output "=== server start ==="
& $mineru server start 2>&1 | Select-Object -Last 8

Write-Output "=== wait health (port 8000) ==="
$ok = $false
for ($i = 0; $i -lt 60; $i++) {
  try {
    $r = Invoke-RestMethod "http://127.0.0.1:8000/v1/health" -TimeoutSec 2
    Write-Output "[OK] health $($r.version)"
    $ok = $true
    break
  } catch { Start-Sleep -Seconds 3 }
}
if (-not $ok) { Write-Output "[WARN] health not reachable, trying parse anyway" }

foreach ($n in 1..12) {
  $name = "{0:d2}" -f $n
  $src = Join-Path $img "$name.png"
  $dst = Join-Path $out "$name.md"
  $sw = [Diagnostics.Stopwatch]::StartNew()
  Write-Output "=== parse $name ==="
  & $mineru parse $src --tier advanced -o $dst --wait 900 --force 2>&1 | Select-Object -Last 6
  $len = if (Test-Path $dst) { (Get-Item $dst).Length } else { -1 }
  Write-Output ("[$name] elapsed={0}s size={1}B" -f [math]::Round($sw.Elapsed.TotalSeconds, 1), $len)
}

Write-Output "=== done ==="
