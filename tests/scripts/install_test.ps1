# SPDX-License-Identifier: Apache-2.0
# Tests scripts/install.ps1 against a fake release directory (downloads are file copies). The fake
# "binary" is a shell script, so this runs with PowerShell on Linux; the script's file handling is the same.
$ErrorActionPreference = 'Stop'
$Script = Join-Path $PSScriptRoot '../../scripts/install.ps1'
$Work = Join-Path ([IO.Path]::GetTempPath()) ("krishiv-ps1-test-" + [Guid]::NewGuid())
$Artifact = 'krishiv-windows-x86_64.exe'
$Fails = 0

function New-Release($Name, $Body) {
    $dir = Join-Path $Work $Name
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $file = Join-Path $dir $Artifact
    Set-Content -NoNewline -Path $file -Value "#!/bin/sh`n$Body`n"
    & chmod +x $file
    $sum = (Get-FileHash -Algorithm SHA256 $file).Hash.ToLower()
    Set-Content -Path (Join-Path $dir 'SHA256SUMS') -Value "$sum  $Artifact"
    return $dir
}

# Runs the installer; `Invoke-WebRequest` is replaced by a copy from the release directory.
function Invoke-Install($Release, $Dir) {
    $env:PROCESSOR_ARCHITECTURE = 'AMD64'
    $env:KRISHIV_BASE_URL = $Release
    $env:KRISHIV_INSTALL_DIR = $Dir
    function global:Invoke-WebRequest { param([switch]$UseBasicParsing, $Uri, $OutFile) Copy-Item $Uri $OutFile }
    try { & $Script *>&1 | Out-String } catch { "FAILED: $_" } finally { Remove-Item function:global:Invoke-WebRequest }
}

function Assert($Name, $Condition, $Log) {
    if ($Condition) { Write-Host "ok $Name" } else { Write-Host "FAIL $Name`n$Log"; $script:Fails++ }
}

try {
    $good = New-Release 'good' 'echo krishiv 1'
    $next = New-Release 'next' 'echo krishiv 2'
    $broken = New-Release 'broken' 'exit 1'
    $dir = Join-Path $Work 'bin'
    $exe = Join-Path $dir 'krishiv.exe'

    $log = Invoke-Install $good $dir
    Assert 'install' ((& $exe) -eq 'krishiv 1') $log
    $log = Invoke-Install $next $dir
    Assert 'upgrade' ((& $exe) -eq 'krishiv 2') $log
    Assert 'no leftovers' (@(Get-ChildItem -Force $dir).Count -eq 1) (Get-ChildItem -Force $dir | Out-String)

    $log = Invoke-Install $broken $dir
    Assert 'broken build refused' (($log -match 'does not run') -and ((& $exe) -eq 'krishiv 2')) $log
    Assert 'broken build leaves nothing' (@(Get-ChildItem -Force $dir).Count -eq 1) (Get-ChildItem -Force $dir | Out-String)

    # The replacement fails (the new build removes its own file after it ran): the old one stays.
    $gone = New-Release 'gone' 'rm -- "$0"; echo krishiv 3'
    $log = Invoke-Install $gone $dir
    Assert 'failed replace keeps the old install' (($log -match 'earlier install is unchanged') -and ((& $exe) -eq 'krishiv 2')) $log
    Assert 'failed replace leaves nothing' (@(Get-ChildItem -Force $dir).Count -eq 1) (Get-ChildItem -Force $dir | Out-String)

    # A first install whose rename fails installs nothing.
    $fresh = Join-Path $Work 'fresh'
    function global:Move-Item {
        param($LiteralPath, $Destination)
        if ($LiteralPath -like '*.new.exe') { throw 'injected move failure' }
        Microsoft.PowerShell.Management\Move-Item -LiteralPath $LiteralPath -Destination $Destination
    }
    try { $log = Invoke-Install $good $fresh } finally { Remove-Item -LiteralPath Function:\Move-Item }
    Assert 'failed first install leaves nothing' (($log -match 'could not replace') -and (@(Get-ChildItem -Force $fresh).Count -eq 0)) $log

    # Brackets in the directory are not a wildcard pattern.
    $odd = Join-Path $Work 'od[d] bin'
    $null = Invoke-Install $good $odd
    $log = Invoke-Install $next $odd
    $files = @(Get-ChildItem -Force -LiteralPath $odd)
    Assert 'install and upgrade under brackets' (($files.Count -eq 1) -and ((& (Join-Path $odd 'krishiv.exe')) -eq 'krishiv 2')) $log
} finally {
    Remove-Item -Recurse -Force $Work -ErrorAction SilentlyContinue
}
if ($Fails -ne 0) { Write-Host "$Fails failure(s)"; exit 1 }
Write-Host 'all install.ps1 tests passed'
