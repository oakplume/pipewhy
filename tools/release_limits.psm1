$ErrorActionPreference = 'Stop'

function Test-ReleaseInteger($Value,[long]$Expected) {
    ($Value -is [int] -or $Value -is [long]) -and $Value -eq $Expected
}

function Read-ReleaseDocument([string]$Path) {
    $bytes = [IO.File]::ReadAllBytes([IO.Path]::GetFullPath($Path))
    [ordered]@{
        document=([Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json -AsHashtable);
        sha256=[Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($bytes)).ToLowerInvariant()
    }
}

function Assert-ReleaseMetric($Value,[string]$Name,[bool]$Integral=$false) {
    if (($Value -isnot [double] -and $Value -isnot [long] -and $Value -isnot [int]) -or -not [double]::IsFinite($Value) -or $Value -le 0) { throw "Invalid positive numeric $Name" }
    if ($Integral -and ($Value -ne [Math]::Truncate($Value) -or $Value -gt 9007199254740992)) { throw "Invalid exact integral $Name" }
}

function Read-ReleaseTrial([string]$Path) {
    $jobDocument = Read-ReleaseDocument $Path
    $job = $jobDocument.document
    if ($job.format -isnot [string] -or $job.format -cne 'pipewhy.windows-job-measurement' -or -not (Test-ReleaseInteger $job.version 1) -or -not (Test-ReleaseInteger $job.exit_code 0)) {
        throw 'Measurement is not a successful version1 Windows job'
    }
    if ($job.measured_paths_dirty -isnot [bool] -or $job.measured_paths_dirty) {
        throw 'Calibration/acceptance requires clean measured source paths'
    }
    if ($job.measured_source_tree_sha256 -notmatch '^[0-9a-f]{64}$' -or $job.poetry_lock_sha256 -notmatch '^[0-9a-f]{64}$') {
        throw 'Measurement lacks its source or lock identity'
    }
    foreach ($name in @('wall_seconds','peak_job_committed_bytes')) {
        Assert-ReleaseMetric $job[$name] $name ($name -eq 'peak_job_committed_bytes')
    }
    $arguments = @($job.arguments)
    $index = [Array]::IndexOf($arguments, '--output')
    if ($index -lt 0 -or $index + 1 -ge $arguments.Count) { throw 'Measurement lacks its workload output argument' }
    $reportPath = [IO.Path]::GetFullPath([string]$arguments[$index + 1], (Get-Location).Path)
    $reportDocument = Read-ReleaseDocument $reportPath
    $report = $reportDocument.document
    $reportHash = $reportDocument.sha256
    if ($job.workload_report_sha256 -ne $reportHash) { throw 'Workload report changed after measurement' }
    if (-not (Test-ReleaseInteger $report.version 1) -or $report.limits_frozen -isnot [bool] -or $report.limits_frozen) {
        throw 'Workload report has an unsupported version or acceptance claim'
    }
    switch ($report.workload) {
        'mixed-10000-v1' {
            if ($report.format -isnot [string] -or $report.format -cne 'pipewhy.component-calibration' -or @($report.reports).Count -ne 2) { throw 'Invalid mixed workload report' }
            if (($report.reports.profile -join ',') -cne 'strict-v1,logical-v1' -or @($report.reports | Where-Object { -not (Test-ReleaseInteger $_.records 10000) }).Count) { throw 'Mixed workload dimensions differ' }
        }
        'enron-full-local-cpu3-v1' {
            if ($report.format -isnot [string] -or $report.format -cne 'pipewhy.pipeline-calibration' -or -not (Test-ReleaseInteger $report.records 517401) -or $report.source_revision -isnot [string] -or $report.source_revision -cne 'cfc06c758093d90993abce1a43668fb7357258a6') { throw 'Full Enron workload dimensions or revision differ' }
        }
        default { throw 'Unknown versioned release workload' }
    }
    [ordered]@{
        workload=$report.workload; measurement=$job;
        measurement_sha256=$jobDocument.sha256;
        report_sha256=$reportHash
    }
}

function Write-NewReleaseJson([string]$Path, $Document) {
    $absolute = [IO.Path]::GetFullPath($Path, (Get-Location).Path)
    $stream = [IO.File]::Open($absolute,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write)
    try {
        $bytes = [Text.Encoding]::UTF8.GetBytes(($Document | ConvertTo-Json -Depth 15))
        $stream.Write($bytes)
        $stream.Flush($true)
    }
    finally { $stream.Dispose() }
}

function New-LocalReleaseLimits {
    param(
        [Parameter(Mandatory=$true)][string[]]$Measurements,
        [Parameter(Mandatory=$true)][string]$Hardware,
        [Parameter(Mandatory=$true)][string]$Output
    )
    $trials = @($Measurements | ForEach-Object { Read-ReleaseTrial $_ })
    $groups = @($trials | Group-Object -Property { $_.workload })
    if ($trials.Count -ne 6 -or $groups.Count -ne 2 -or @($groups | Where-Object Count -ne 3).Count) {
        throw 'Freeze requires3 independent trials for each of the2 selected workloads'
    }
    if (@($trials.measurement_sha256 | Select-Object -Unique).Count -ne 6) { throw 'Calibration measurements must be distinct' }
    if (@($trials.report_sha256 | Select-Object -Unique).Count -ne 6) { throw 'Calibration workload reports must be distinct' }
    $source = @($trials.measurement.measured_source_tree_sha256 | Select-Object -Unique)
    $locks = @($trials.measurement.poetry_lock_sha256 | Select-Object -Unique)
    $environments = @($trials | ForEach-Object { $_.measurement.provenance | ConvertTo-Json -Depth 8 -Compress } | Select-Object -Unique)
    if ($source.Count -ne 1 -or $locks.Count -ne 1 -or $environments.Count -ne 1) { throw 'Calibration source, lock or environment changed' }
    $hardwareDocument = Get-Content -LiteralPath $Hardware -Raw | ConvertFrom-Json -AsHashtable
    if (($hardwareDocument | ConvertTo-Json -Depth 8 -Compress) -ne ($trials[0].measurement.provenance.hardware | ConvertTo-Json -Depth 8 -Compress)) { throw 'Hardware manifest differs from the measured machine' }
    $limits = [ordered]@{}
    foreach ($group in $groups) {
        $runtime = ($group.Group.measurement.wall_seconds | Measure-Object -Maximum).Maximum
        $memory = ($group.Group.measurement.peak_job_committed_bytes | Measure-Object -Maximum).Maximum
        $limits[$group.Name] = [ordered]@{
            wall_seconds=[Math]::Ceiling($runtime * 1.5);
            peak_job_committed_bytes=[long]([Math]::Ceiling($memory * 1.25 / 16777216) * 16777216);
            calibration_max_wall_seconds=$runtime;
            calibration_max_peak_job_committed_bytes=$memory
        }
        Assert-ReleaseMetric $limits[$group.Name].wall_seconds 'calibrated runtime'
        Assert-ReleaseMetric $limits[$group.Name].peak_job_committed_bytes 'calibrated memory' $true
    }
    $document = [ordered]@{
        format='pipewhy.local-release-limits';version=1;status='frozen';
        frozen_at_utc=(Get-Date).ToUniversalTime().ToString('o');
        measured_source_tree_sha256=$source[0];poetry_lock_sha256=$locks[0];
        provenance=$trials[0].measurement.provenance;
        hardware=$hardwareDocument;
        hardware_sha256=(Get-FileHash -LiteralPath $Hardware -Algorithm SHA256).Hash.ToLowerInvariant();
        runtime_headroom_percent=50;memory_headroom_percent=25;
        memory_scope='Aggregate committed private Windows job memory; excludes GPU VRAM';
        limits=$limits;
        calibration=@($trials | ForEach-Object { [ordered]@{ workload=$_.workload;measurement_sha256=$_.measurement_sha256;report_sha256=$_.report_sha256;source_commit=$_.measurement.source_commit } })
    }
    Write-NewReleaseJson $Output $document
    $checksum = (Get-FileHash -LiteralPath $Output -Algorithm SHA256).Hash.ToLowerInvariant()
    $checksumStream = [IO.File]::Open([IO.Path]::GetFullPath($Output + '.sha256'),[IO.FileMode]::CreateNew,[IO.FileAccess]::Write)
    try { $checksumStream.Write([Text.Encoding]::UTF8.GetBytes($checksum)); $checksumStream.Flush($true) }
    finally { $checksumStream.Dispose() }
    $document
}

function Invoke-LocalReleaseAcceptance {
    param(
        [Parameter(Mandatory=$true)][string]$Limits,
        [Parameter(Mandatory=$true)][string]$Measurement,
        [Parameter(Mandatory=$true)][string]$Hardware,
        [Parameter(Mandatory=$true)][string]$Output
    )
    $limitsDocument = Read-ReleaseDocument $Limits
    $limitsHash = $limitsDocument.sha256
    if ((Get-Content -LiteralPath ($Limits + '.sha256') -Raw) -cne $limitsHash) { throw 'Frozen limits checksum changed' }
    $frozen = $limitsDocument.document
    if ($frozen.format -isnot [string] -or $frozen.format -cne 'pipewhy.local-release-limits' -or -not (Test-ReleaseInteger $frozen.version 1) -or $frozen.status -isnot [string] -or $frozen.status -cne 'frozen') { throw 'Acceptance requires version1 frozen limits' }
    $trial = Read-ReleaseTrial $Measurement
    $job = $trial.measurement
    $environment = $job.provenance | ConvertTo-Json -Depth 8 -Compress
    $expectedEnvironment = $frozen.provenance | ConvertTo-Json -Depth 8 -Compress
    if ($job.measured_source_tree_sha256 -ne $frozen.measured_source_tree_sha256 -or $job.poetry_lock_sha256 -ne $frozen.poetry_lock_sha256 -or $environment -ne $expectedEnvironment) { throw 'Holdout source, lock or environment differs from calibration' }
    if ((Get-FileHash -LiteralPath $Hardware -Algorithm SHA256).Hash.ToLowerInvariant() -ne $frozen.hardware_sha256) { throw 'Holdout hardware differs from calibration' }
    if ($trial.measurement_sha256 -in $frozen.calibration.measurement_sha256 -or $trial.report_sha256 -in $frozen.calibration.report_sha256) { throw 'A calibration trial cannot be reused as its own holdout' }
    $limit = $frozen.limits[$trial.workload]
    if (-not $limit) { throw 'No frozen limit for this workload' }
    Assert-ReleaseMetric $limit.wall_seconds 'frozen runtime'
    Assert-ReleaseMetric $limit.peak_job_committed_bytes 'frozen memory' $true
    $passed = $job.wall_seconds -le $limit.wall_seconds -and $job.peak_job_committed_bytes -le $limit.peak_job_committed_bytes
    $result = [ordered]@{
        format='pipewhy.local-release-acceptance';version=1;workload=$trial.workload;passed=$passed;
        measurement_sha256=$trial.measurement_sha256;report_sha256=$trial.report_sha256;
        limits_sha256=(Get-FileHash -LiteralPath $Limits -Algorithm SHA256).Hash.ToLowerInvariant();
        observed_wall_seconds=$job.wall_seconds;observed_peak_job_committed_bytes=$job.peak_job_committed_bytes;
        limits=$limit;measured_source_tree_sha256=$job.measured_source_tree_sha256
    }
    Write-NewReleaseJson $Output $result
    if (-not $passed) { throw 'Frozen local runtime or memory limit exceeded; failure receipt retained' }
    $result
}

Export-ModuleMember -Function New-LocalReleaseLimits,Invoke-LocalReleaseAcceptance
