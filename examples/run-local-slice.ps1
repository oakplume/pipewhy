param(
    [Parameter(Mandatory = $true)]
    [string]$OutputDirectory,
    [ValidateSet('reference', 'cpu', 'cuda', 'auto')]
    [string]$Backend = 'reference',
    [string]$FixtureDirectory = (Join-Path $PSScriptRoot '../tests/fixtures/local')
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$repository = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$poetry = Join-Path $repository '.tools/poetry/Scripts/poetry.exe'
if (-not (Test-Path -LiteralPath $poetry -PathType Leaf)) {
    throw 'Install the documented local Poetry environment before running this example.'
}
$fixture = (Resolve-Path -LiteralPath $FixtureDirectory).Path.Replace('\', '/')
$destination = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputDirectory)
if (Test-Path -LiteralPath $destination) {
    throw 'Choose a new output directory; this example preserves existing results.'
}
New-Item -ItemType Directory -Path $destination | Out-Null
$configuration = Join-Path $destination 'pipewhy.toml'
$sourceLiteral = ConvertTo-Json -InputObject $fixture -Compress
@"
schema_version=1
[store]
path="store"
[sources.fixture]
kind="local-fixture"
path=$sourceLiteral
"@ | Set-Content -LiteralPath $configuration -Encoding utf8NoBOM
$receipts = [System.Collections.Generic.List[object]]::new()

function Invoke-Result {
    param([string]$Filename, [int]$ExpectedExit, [string[]]$CommandArguments)
    & $poetry run pipewhy @CommandArguments --output (Join-Path $destination $Filename)
    $commandExit = $LASTEXITCODE
    if ($commandExit -ne $ExpectedExit) {
        throw "$Filename returned $commandExit; expected $ExpectedExit. Inspect the diagnostic above."
    }
    $receipts.Add(@{
        output = $Filename
        exit_code = $commandExit
        sha256 = (Get-FileHash -LiteralPath (Join-Path $destination $Filename) -Algorithm SHA256).Hash.ToLowerInvariant()
    })
}

$baseline = 'a' * 32
$mutation = 'b' * 32
$missing = 'c' * 32
$registry = 'd' * 32
$store = Join-Path $destination 'store'
Push-Location -LiteralPath $repository
try {
    foreach ($capture in @(
        @('baseline-v1', $baseline, 0),
        @('mutation-v1', $mutation, 0),
        @('missing-v1', $missing, 4)
    )) {
        Invoke-Result "$($capture[0]).scan.json" $capture[2] @(
            'scan', 'fixture', '--config', $configuration, '--source-version', $capture[0],
            '--snapshot-id', $capture[1], '--retain', 'value', '--backend', $Backend,
            '--batch-size', '1', '--format', 'json'
        )
    }
    # Queries below use only the saved store; no source configuration is supplied.
    Invoke-Result 'mutation.diff.json' 1 @('diff', $baseline, $mutation, '--store', $store, '--format', 'json')
    Invoke-Result 'missing.diff.json' 4 @('diff', $baseline, $missing, '--store', $store, '--format', 'json')
    Invoke-Result 'baseline.why.json' 0 @(
        'why', $baseline, $baseline, '--store', $store, '--incident-window-ns', '100',
        '--incident-clock', 'fixture-clock', '--format', 'json'
    )
    Invoke-Result 'mutation.why.json' 1 @(
        'why', $baseline, $mutation, '--store', $store, '--incident-window-ns', '100',
        '--incident-clock', 'fixture-clock', '--save-registry', $registry, '--format', 'json'
    )
    Invoke-Result 'mutation.repeat.json' 1 @(
        'why', $baseline, $mutation, '--store', $store, '--registry-snapshot', $registry, '--format', 'json'
    )
    Invoke-Result 'mutation.why.txt' 1 @(
        'why', $baseline, $mutation, '--store', $store, '--registry-snapshot', $registry,
        '--format', 'text', '--ascii', '--width', '200'
    )
    Invoke-Result 'mutation.impact.json' 1 @(
        'export', 'impact', $baseline, $mutation, '--store', $store, '--artifact-id', '1', '--format', 'json'
    )
    Invoke-Result 'mutation.diff.csv' 1 @(
        'export', 'diff', $baseline, $mutation, '--store', $store, '--format', 'csv',
        '--metadata', (Join-Path $destination 'mutation.diff.metadata.json')
    )
    Invoke-Result 'lineage.dot' 0 @(
        'export', 'lineage', $mutation, '--store', $store, '--artifact-id', '1', '--all-depths', '--format', 'dot'
    )
    Invoke-Result 'historical-detail.json' 4 @(
        'diff', $baseline, $mutation, '--store', $store, '--resolution', 'value', '--format', 'json'
    )
    Invoke-Result 'integrity.json' 1 @(
        'report', 'integrity', $baseline, $mutation, '--store', $store, '--registry-snapshot', $registry,
        '--impact-from-id', '1', '--format', 'json'
    )
    @{
        format = 'pipewhy.local-slice-receipt'
        version = 1
        backend = $Backend
        powershell_version = $PSVersionTable.PSVersion.ToString()
        created_at = [DateTimeOffset]::UtcNow.ToString('o')
        commands = $receipts
    } | ConvertTo-Json -Depth 5 |
        Set-Content -LiteralPath (Join-Path $destination 'receipt.json') -Encoding utf8NoBOM
    Write-Output "Saved the local slice to $destination"
}
finally {
    Pop-Location
}
