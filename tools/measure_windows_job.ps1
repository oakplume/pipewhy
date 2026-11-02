param(
    [Parameter(Mandatory=$true)][string]$Script,
    [Parameter(Mandatory=$true)][string]$Output,
    [ValidateRange(1,86400)][int]$TimeoutSeconds=3600,
    [string[]]$ScriptArguments=@(),
    [string]$ArgumentsFile=''
)
$ErrorActionPreference = 'Stop'
if ($ArgumentsFile) {
    if ($ScriptArguments.Count) { throw 'Provide either arguments or an arguments file' }
    $taskDecodedArguments = Get-Content -LiteralPath $ArgumentsFile -Raw | ConvertFrom-Json
    foreach ($taskArgument in @($taskDecodedArguments)) {
        if ($taskArgument -isnot [string]) { throw 'Every benchmark argument must be a string' }
    }
    $ScriptArguments = @($taskDecodedArguments)
}
Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
public sealed class PipeWhyBenchmarkJob : IDisposable {
    [StructLayout(LayoutKind.Sequential)] public struct BasicLimits {
        public long ProcessTime, JobTime;
        public uint Flags;
        public UIntPtr MinimumWorkingSet, MaximumWorkingSet;
        public uint ActiveProcessLimit;
        public UIntPtr Affinity;
        public uint PriorityClass, SchedulingClass;
    }
    [StructLayout(LayoutKind.Sequential)] public struct IoCounters {
        public ulong ReadOperations, WriteOperations, OtherOperations;
        public ulong ReadBytes, WriteBytes, OtherBytes;
    }
    [StructLayout(LayoutKind.Sequential)] public struct ExtendedLimits {
        public BasicLimits Basic;
        public IoCounters Io;
        public UIntPtr ProcessMemoryLimit, JobMemoryLimit;
        public UIntPtr PeakProcessMemory, PeakJobMemory;
    }
    [DllImport("kernel32.dll", SetLastError=true, CharSet=CharSet.Unicode)]
    static extern IntPtr CreateJobObject(IntPtr attributes, string name);
    [DllImport("kernel32.dll", SetLastError=true)]
    [return:MarshalAs(UnmanagedType.Bool)]
    static extern bool SetInformationJobObject(IntPtr job, int infoClass, ref ExtendedLimits info, uint length);
    [DllImport("kernel32.dll", SetLastError=true)]
    [return:MarshalAs(UnmanagedType.Bool)]
    static extern bool QueryInformationJobObject(IntPtr job, int infoClass, out ExtendedLimits info, uint length, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError=true)]
    [return:MarshalAs(UnmanagedType.Bool)]
    static extern bool AssignProcessToJobObject(IntPtr job, IntPtr process);
    [DllImport("kernel32.dll", SetLastError=true)]
    [return:MarshalAs(UnmanagedType.Bool)]
    static extern bool CloseHandle(IntPtr handle);
    IntPtr job;
    public PipeWhyBenchmarkJob() {
        job = CreateJobObject(IntPtr.Zero, null);
        if (job == IntPtr.Zero) throw new Win32Exception();
        var limits = new ExtendedLimits();
        limits.Basic.Flags = 0x2000; // Kill only this benchmark's process tree on disposal.
        if (!SetInformationJobObject(job, 9, ref limits, (uint)Marshal.SizeOf<ExtendedLimits>())) {
            var error = new Win32Exception(); Dispose(); throw error;
        }
    }
    public void Assign(IntPtr process) {
        if (!AssignProcessToJobObject(job, process)) throw new Win32Exception();
    }
    public ExtendedLimits Read() {
        ExtendedLimits info;
        if (!QueryInformationJobObject(job, 9, out info, (uint)Marshal.SizeOf<ExtendedLimits>(), IntPtr.Zero)) throw new Win32Exception();
        return info;
    }
    public void Dispose() {
        if (job != IntPtr.Zero) {
            var owned = job; job = IntPtr.Zero;
            if (!CloseHandle(owned)) throw new Win32Exception();
        }
    }
}
'@
$taskRoot = (Get-Location).Path
$taskScript = (Resolve-Path -LiteralPath $Script).Path
$taskOutput = [System.IO.Path]::GetFullPath($Output, $taskRoot)
$taskPython = Join-Path $taskRoot '.venv/Scripts/python.exe'
function Read-MeasuredSource {
    $taskSourcePaths = @(rg --files --hidden --no-ignore src/pipewhy -g '*.py')
    if ($LASTEXITCODE -ne 0) { throw 'Could not enumerate measured package source' }
    $taskSourcePaths += @('tools/benchmarks.py','tools/measure_windows_job.ps1','tools/release_limits.psm1','pyproject.toml','poetry.lock')
    $taskSourceLines = foreach ($taskSourcePath in ($taskSourcePaths | Sort-Object -Unique)) {
        $taskRelative = $taskSourcePath.Replace('\','/')
        $taskHash = (Get-FileHash -LiteralPath $taskSourcePath -Algorithm SHA256).Hash.ToLowerInvariant()
        "${taskRelative}:$taskHash"
    }
    $taskSourceBytes = [System.Text.Encoding]::UTF8.GetBytes(($taskSourceLines -join "`n"))
    [Convert]::ToHexString([System.Security.Cryptography.SHA256]::HashData($taskSourceBytes)).ToLowerInvariant()
}
$taskSourceHash = Read-MeasuredSource
$taskSourceCommit = (& git rev-parse HEAD)
if ($LASTEXITCODE -ne 0) { throw 'Could not identify benchmark source commit' }
$taskMeasuredChanges = @(& git status --porcelain -- src/pipewhy tools/benchmarks.py tools/measure_windows_job.ps1 tools/release_limits.psm1 pyproject.toml poetry.lock)
if ($LASTEXITCODE -ne 0) { throw 'Could not check measured source changes' }
$taskProvenanceCode = @'
import importlib.metadata
import json
import os
import platform
import unicodedata

def version(name: str) -> str | None:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None

names = ('numpy','numba','numba-cuda','cuda-bindings','pyarrow')
settings = ('NUMBA_NUM_THREADS','NUMBA_ENABLE_CUDASIM','NUMBA_CUDA_USE_NVIDIA_BINDING','NUMBA_CUDA_USE_NVIDIA_BINDINGS','CUDA_VISIBLE_DEVICES','NUMBA_THREADING_LAYER','OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS')
print(json.dumps({'python':platform.python_version(),'platform':platform.platform(),'unicode_version':unicodedata.unidata_version,'dependencies':{name:version(name) for name in names},'environment':{name:os.environ.get(name) for name in settings}}))
'@
$taskProvenanceJson = & $taskPython -X utf8 -c $taskProvenanceCode
if ($LASTEXITCODE -ne 0) { throw 'Could not capture benchmark interpreter provenance' }
$taskProvenance = $taskProvenanceJson | ConvertFrom-Json
$taskCpu = Get-CimInstance Win32_Processor
$taskSystem = Get-CimInstance Win32_ComputerSystem
$taskGpu = @()
if (Get-Command nvidia-smi -ErrorAction SilentlyContinue) {
    $taskGpu = @(& nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv,noheader,nounits)
    if ($LASTEXITCODE -ne 0) { throw 'Could not capture NVIDIA hardware identity' }
}
$taskHardware = [ordered]@{
    cpu_name=$taskCpu.Name.Trim();physical_cores=$taskCpu.NumberOfCores;
    logical_processors=$taskCpu.NumberOfLogicalProcessors;
    installed_ram_bytes=$taskSystem.TotalPhysicalMemory;nvidia_gpu=$taskGpu
}
$taskProvenance | Add-Member -NotePropertyName hardware -NotePropertyValue $taskHardware
$taskReportPath = $null
$taskReportIndex = [Array]::IndexOf($ScriptArguments,'--output')
if ($taskScript.EndsWith('benchmarks.py') -and $taskReportIndex -ge 0) {
    if ($taskReportIndex + 1 -ge $ScriptArguments.Count) { throw 'Workload output path is missing' }
    $taskReportPath = [IO.Path]::GetFullPath($ScriptArguments[$taskReportIndex + 1],$taskRoot)
    if (Test-Path -LiteralPath $taskReportPath) { throw 'Workload trial output already exists; use a fresh path' }
}
$taskInfo = [System.Diagnostics.ProcessStartInfo]::new($taskPython)
$taskInfo.UseShellExecute = $false
$taskInfo.CreateNoWindow = $true
$taskInfo.RedirectStandardOutput = $true
$taskInfo.RedirectStandardError = $true
$taskInfo.WorkingDirectory = $taskRoot
$taskInfo.ArgumentList.Add('-X')
$taskInfo.ArgumentList.Add('utf8')
$taskInfo.ArgumentList.Add($taskScript)
foreach ($taskArgument in $ScriptArguments) { $taskInfo.ArgumentList.Add($taskArgument) }
$taskJob = [PipeWhyBenchmarkJob]::new()
$taskProcess = [System.Diagnostics.Process]::new()
$taskProcess.StartInfo = $taskInfo
$taskClock = [System.Diagnostics.Stopwatch]::StartNew()
try {
    if (-not $taskProcess.Start()) { throw 'Could not start benchmark process' }
    $taskJob.Assign($taskProcess.Handle)
    $taskStdout = $taskProcess.StandardOutput.ReadToEndAsync()
    $taskStderr = $taskProcess.StandardError.ReadToEndAsync()
    if (-not $taskProcess.WaitForExit($TimeoutSeconds * 1000)) {
        throw "Benchmark exceeded timeout of $TimeoutSeconds seconds"
    }
    $taskClock.Stop()
    $taskMemory = $taskJob.Read()
    if ((Read-MeasuredSource) -ne $taskSourceHash) { throw 'Measured source changed during the benchmark' }
    $taskReportHash = $null
    if ($taskReportPath -and $taskProcess.ExitCode -eq 0) {
        $taskReportHash = (Get-FileHash -LiteralPath $taskReportPath -Algorithm SHA256).Hash.ToLowerInvariant()
    }
    $taskStdout.GetAwaiter().GetResult() | Set-Content -LiteralPath ($taskOutput + '.stdout.txt')
    $taskStderr.GetAwaiter().GetResult() | Set-Content -LiteralPath ($taskOutput + '.stderr.txt')
    $taskResult = [ordered]@{
        format='pipewhy.windows-job-measurement'; version=1;
        measured_at_utc=(Get-Date).ToUniversalTime().ToString('o');
        script=$taskScript; arguments=$ScriptArguments;
        exit_code=$taskProcess.ExitCode;
        wall_seconds=$taskClock.Elapsed.TotalSeconds;
        peak_job_committed_bytes=$taskMemory.PeakJobMemory.ToUInt64();
        peak_process_committed_bytes=$taskMemory.PeakProcessMemory.ToUInt64();
        memory_scope='Windows job including child processes; committed private memory; excludes GPU VRAM';
        python=$taskPython;
        source_commit=$taskSourceCommit;
        measured_source_tree_sha256=$taskSourceHash;
        measured_paths_dirty=($taskMeasuredChanges.Count -ne 0);
        poetry_lock_sha256=(Get-FileHash -LiteralPath poetry.lock -Algorithm SHA256).Hash.ToLowerInvariant();
        workload_report_sha256=$taskReportHash;
        provenance=$taskProvenance
    }
    $taskResult | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $taskOutput
    $taskResult | ConvertTo-Json -Depth 5
    if ($taskProcess.ExitCode -ne 0) { exit $taskProcess.ExitCode }
}
finally {
    $taskJob.Dispose()
    $taskProcess.Dispose()
}
