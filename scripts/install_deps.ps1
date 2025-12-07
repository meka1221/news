<#
Install Python dependencies for this project.

Usage (PowerShell):
  .\scripts\install_deps.ps1

This script will try to find a Python executable and run:
  python -m pip install --upgrade pip
  python -m pip install -r requirements.txt

It exits with non-zero code on failure.
#>
try {
    $python = & python -V 2>&1 | Out-String
} catch {
    $python = $null
}
if (-not $python) {
    try {
        $python = & py -V 2>&1 | Out-String
        $pyCmd = 'py'
    } catch {
        $python = $null
    }
} else {
    $pyCmd = 'python'
}

if (-not $python) {
    Write-Error "Python not found in PATH. Please install Python 3.8+ and ensure 'python' or 'py' is available."
    exit 1
}

Write-Output "Found Python: $python"

try {
    & $pyCmd -m pip install --upgrade pip
    & $pyCmd -m pip install -r ..\requirements.txt
    Write-Output "Dependencies installed successfully."
} catch {
    Write-Error "Failed to install dependencies: $_"
    exit 2
}