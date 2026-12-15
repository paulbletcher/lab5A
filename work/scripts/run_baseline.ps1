<#
.SYNOPSIS
    Runs the analyst's Pandas baseline once on one dataset and records evidence.

.DESCRIPTION
    Measures how the analyst's Pandas script (analyst_promo_report.py) behaves
    inside its pinned "laptop" container (2 CPUs, 2 GB RAM, no swap):
      - exit code, and whether the kernel killed it for running out of memory (137)
      - wall-clock time
      - memory and CPU use, sampled about once per second with docker stats
    Evidence is written to work/evidence/phase1/baseline/:
      <dataset>_output.log   console output of the run
      <dataset>_stats.csv    docker stats samples (appended across runs)
      baseline_runs.csv      one summary row per run

.PARAMETER Dataset
    Folder name under /home/jovyan/data in the container, for example:
    dev, scale_0.1, scale_0.25, scale_0.5, history

.EXAMPLE
    # Run from the lab folder (where docker-compose.yml is), with the stack up:
    .\work\scripts\run_baseline.ps1 -Dataset dev
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^[A-Za-z0-9_.-]+$')]
    [string]$Dataset
)

$ErrorActionPreference = 'Stop'
$inv = [Globalization.CultureInfo]::InvariantCulture
$utf8 = New-Object System.Text.UTF8Encoding($false)

# Check we are in the lab folder and prepare the evidence folder and file paths.
if (-not (Test-Path -LiteralPath 'docker-compose.yml')) {
    throw "Run this script from the lab folder (the one containing docker-compose.yml)."
}
$evidenceDir = Join-Path (Get-Location).Path 'work\evidence\phase1\baseline'
New-Item -ItemType Directory -Force -Path $evidenceDir | Out-Null
$statsCsv = Join-Path $evidenceDir "$($Dataset)_stats.csv"
$outputLog = Join-Path $evidenceDir "$($Dataset)_output.log"
$runsCsv = Join-Path $evidenceDir 'baseline_runs.csv'
if (-not (Test-Path -LiteralPath $statsCsv)) {
    [IO.File]::WriteAllText($statsCsv, "timestamp,container,mem_usage,mem_percent,cpu_percent`n", $utf8)
}

# Tell docker-compose.yml which dataset the pandas service should read.
$env:BASELINE_DATASET = $Dataset

# Start a background job that samples docker stats for the pandas container about once per second.
$sampler = Start-Job -ArgumentList $statsCsv -ScriptBlock {
    param($csvPath)
    $enc = New-Object System.Text.UTF8Encoding($false)
    while ($true) {
        $ts = (Get-Date).ToString('o')
        $rows = docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}' 2>$null
        foreach ($row in $rows) {
            $p = $row -split '\|'
            if ($p.Count -ge 4 -and $p[0] -like '*pandas*') {
                $memUsed = ($p[1] -split '/')[0].Trim()
                $line = '{0},{1},{2},{3},{4}' -f $ts, $p[0], $memUsed, $p[2].Trim().TrimEnd('%'), $p[3].Trim().TrimEnd('%')
                [IO.File]::AppendAllText($csvPath, $line + "`n", $enc)
            }
        }
        Start-Sleep -Seconds 1
    }
}

# Run the baseline once, timing it and capturing its console output and exit code.
$startTime = Get-Date
$watch = [Diagnostics.Stopwatch]::StartNew()
$exitCode = $null
try {
    $ErrorActionPreference = 'Continue'
    $output = docker compose --profile baseline run --rm pandas 2>&1 |
        ForEach-Object { $line = "$_"; Write-Host $line; $line }
    $exitCode = $LASTEXITCODE
}
finally {
    $ErrorActionPreference = 'Stop'
    $watch.Stop()
    # Stop the sampling job (give it a moment to catch the final sample first).
    Start-Sleep -Seconds 1
    Stop-Job -Job $sampler
    Remove-Job -Job $sampler -Force
    Remove-Item Env:\BASELINE_DATASET -ErrorAction SilentlyContinue
}
[IO.File]::WriteAllLines($outputLog, [string[]]@($output), $utf8)
$elapsed = [math]::Round($watch.Elapsed.TotalSeconds, 1)

# Find the peak memory (in MiB) among the samples taken during this run.
function ConvertTo-MiB([string]$value) {
    if ($value -match '^\s*([\d.]+)\s*([A-Za-z]+)\s*$') {
        $n = [double]::Parse($Matches[1], $inv)
        switch -CaseSensitive ($Matches[2]) {
            'B'   { return $n / 1MB }
            'KiB' { return $n / 1KB }
            'kB'  { return $n * 1000 / 1MB }
            'MiB' { return $n }
            'MB'  { return $n * 1000000 / 1MB }
            'GiB' { return $n * 1KB }
            'GB'  { return $n * 1000000000 / 1MB }
        }
    }
    return $null
}
$samples = @(Import-Csv -LiteralPath $statsCsv | Where-Object {
    [datetimeoffset]::Parse($_.timestamp, $inv) -ge [datetimeoffset]$startTime
})
$memValues = @($samples | ForEach-Object { ConvertTo-MiB $_.mem_usage } | Where-Object { $_ -ne $null })
$peakMiB = ''
if ($memValues.Count -gt 0) {
    $peakMiB = ([math]::Round(($memValues | Measure-Object -Maximum).Maximum, 1)).ToString($inv)
}

# Append one summary row to baseline_runs.csv (creating the header if the file is new).
$killedByOom = ($exitCode -eq 137).ToString().ToLower()
if (-not (Test-Path -LiteralPath $runsCsv)) {
    [IO.File]::WriteAllText($runsCsv, "run_date,dataset,exit_code,killed_by_oom,elapsed_seconds,peak_memory_mib,samples`n", $utf8)
}
$row = '{0},{1},{2},{3},{4},{5},{6}' -f $startTime.ToString('s'), $Dataset, $exitCode, $killedByOom,
    $elapsed.ToString($inv), $peakMiB, $samples.Count
[IO.File]::AppendAllText($runsCsv, $row + "`n", $utf8)

# Print a one-line summary.
Write-Host ("Baseline on {0}: exit {1} (OOM killed: {2}), {3} s, peak {4} MiB over {5} samples -> {6}" -f
    $Dataset, $exitCode, $killedByOom, $elapsed.ToString($inv), $(if ($peakMiB) { $peakMiB } else { 'n/a' }), $samples.Count, $evidenceDir)
