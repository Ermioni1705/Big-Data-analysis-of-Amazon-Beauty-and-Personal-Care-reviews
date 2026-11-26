param([string]$JdkPath = "")
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
if ($JdkPath) {
    $env:JAVA_HOME = $JdkPath
    $env:Path = "$JdkPath\bin;" + $env:Path
}
py -3.11 -m venv .venv
if ($LASTEXITCODE -ne 0) { throw "Install Python 3.11 from python.org, reopen PowerShell and retry." }
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt
if ($LASTEXITCODE -ne 0) { throw "Dependency installation failed" }
& .\.venv\Scripts\python.exe main.py doctor
if ($LASTEXITCODE -ne 0) { throw "Doctor failed. Use Java 17/21 or Docker." }
Write-Host "Use .\.venv\Scripts\python.exe main.py --mode pilot download"
