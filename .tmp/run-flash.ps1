$ErrorActionPreference = "Continue"
$env:MINERU_CACHE_DIR = "E:\Model\mineru_models"
$mineru = "D:\mineru-env\Scripts\mineru.exe"
$ws = "D:\AIcode\deepseek_harness\dsh-interview"
$img = Join-Path $ws ".tmp\shuffle-img"
$out = Join-Path $ws ".tmp\local"
New-Item -ItemType Directory -Force -Path $out | Out-Null

foreach ($n in 2..12) {
  $name = "{0:d2}" -f $n
  $src = Join-Path $img "$name.png"
  $dst = Join-Path $out "$name.md"
  $sw = [Diagnostics.Stopwatch]::StartNew()
  & $mineru parse $src --tier flash -o $dst --wait 900 --force 2>&1 | Select-Object -Last 3
  $len = if (Test-Path $dst) { (Get-Item $dst).Length } else { -1 }
  Write-Output ("[$name] elapsed={0}s size={1}B" -f [math]::Round($sw.Elapsed.TotalSeconds, 1), $len)
}
Write-Output "=== done ==="
