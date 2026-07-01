param(
  [int]$ops = 10000,
  [int]$threads = 100
)

$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$node = Join-Path $root 'node.exe'
$peers = 'peers.json'
$data = Join-Path $root 'data'
$logs = Join-Path $PSScriptRoot '_logs'
$results = Join-Path $PSScriptRoot 'results.csv'

go build -o $node ./cmd/node
if (-not $?) { Write-Output 'build failed'; exit 1 }
if (Test-Path $results) { Remove-Item -Force $results }

$ids = @('n1','n2','n3','n4','n5')
$ports = @{ n1='9001'; n2='9002'; n3='9003'; n4='9004'; n5='9005' }
$script:procs = @{}

function Start-Cluster($fsync, $emin, $emax) {
  if (Test-Path $data) { Remove-Item -Recurse -Force $data }
  if (Test-Path $logs) { Remove-Item -Recurse -Force $logs }
  New-Item -ItemType Directory -Force $logs | Out-Null
  $script:procs = @{}
  foreach ($id in $ids) {
    $script:procs[$id] = Start-Process -FilePath $node -ArgumentList "--id=$id","--port=$($ports[$id])","--data-dir=data","--cluster=$peers","--fsync=$fsync","--election-min=$emin","--election-max=$emax" -WorkingDirectory $root -RedirectStandardError (Join-Path $logs "$id.log") -PassThru -WindowStyle Hidden
  }
  Start-Sleep -Seconds 2
}

function Stop-Cluster {
  Get-Process -Name node -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $node } | Stop-Process -Force -ErrorAction SilentlyContinue
  Start-Sleep -Milliseconds 300
  if (Test-Path $data) { Remove-Item -Recurse -Force $data -ErrorAction SilentlyContinue }
}

function Detect-Leader {
  $best = -1; $L = $null
  foreach ($id in $ids) {
    $f = Join-Path $logs "$id.log"
    if (Test-Path $f) {
      foreach ($line in (Select-String -Path $f -Pattern 'became leader')) {
        if ($line.Line -match 'term=([0-9]+)') { $t = [int]$Matches[1]; if ($t -ge $best) { $best = $t; $L = $id } }
      }
    }
  }
  return $L
}

try {
  foreach ($live in 5, 4, 3) {
    Start-Cluster 'true' 150 300
    $L = Detect-Leader
    $victims = @($ids | Where-Object { $_ -ne $L } | Select-Object -First (5 - $live))
    foreach ($v in $victims) { if ($script:procs[$v]) { Stop-Process -Id $script:procs[$v].Id -Force -ErrorAction SilentlyContinue } }
    Start-Sleep -Seconds 1
    Write-Output ("== part A live=$live (leader=$L, killed=$($victims -join ',')) ==")
    python benchmarks/benchmark.py --mode load --part A --scenario "live$live" --live-nodes $live --threads $threads --total-ops $ops --read-ratio 0 --election-timeout "150-300" --fsync on --out $results
    Stop-Cluster
  }

  foreach ($et in '150-300', '500-1000') {
    $p = $et -split '-'
    Start-Cluster 'true' $p[0] $p[1]
    Write-Output ("== part B electionTimeout=$et ==")
    python benchmarks/benchmark.py --mode failover --part B --scenario "et$et" --live-nodes 5 --election-timeout $et --fsync on --out $results
    Stop-Cluster
  }

  foreach ($fs in 'on', 'off') {
    $flag = if ($fs -eq 'on') { 'true' } else { 'false' }
    Start-Cluster $flag 150 300
    Write-Output ("== part C fsync=$fs ==")
    python benchmarks/benchmark.py --mode load --part C --scenario "fsync$fs" --live-nodes 5 --threads $threads --total-ops $ops --read-ratio 0 --election-timeout "150-300" --fsync $fs --out $results
    Stop-Cluster
  }

  Write-Output '=== BENCHMARKS DONE ==='
  Get-Content $results
}
finally {
  Stop-Cluster
}
