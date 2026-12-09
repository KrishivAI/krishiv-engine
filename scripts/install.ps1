# SPDX-License-Identifier: Apache-2.0
#
# Installs the `krishiv` command line binary on Windows (x86-64):
#
#   irm https://krishiv.ai/install.ps1 | iex
#
# Downloads the binary and SHA256SUMS from the GitHub Release, checks the checksum and only then installs it.
# The Windows build ships with the Windows port (#1002); until a release has `krishiv-windows-x86_64.exe` this
# script stops with a clear message. No admin rights, no PATH edits: it prints the line to add.
#
# Environment: KRISHIV_VERSION (default: the latest release), KRISHIV_INSTALL_DIR (default: $HOME\.krishiv\bin),
# KRISHIV_BASE_URL (mirrors and tests), KRISHIV_DRY_RUN=1 (say what would happen, change nothing).
$ErrorActionPreference = 'Stop'

$Repo = 'KrishivAI/krishiv-engine'
$Artifact = 'krishiv-windows-x86_64.exe'

if ($env:PROCESSOR_ARCHITECTURE -ne 'AMD64') { throw "krishiv-install: no build for $($env:PROCESSOR_ARCHITECTURE)" }

if ($env:KRISHIV_BASE_URL) { $Base = $env:KRISHIV_BASE_URL }
elseif ($env:KRISHIV_VERSION) { $Base = "https://github.com/$Repo/releases/download/v$($env:KRISHIV_VERSION.TrimStart('v'))" }
else { $Base = "https://github.com/$Repo/releases/latest/download" }

$Dir = if ($env:KRISHIV_INSTALL_DIR) { $env:KRISHIV_INSTALL_DIR } else { Join-Path $HOME '.krishiv\bin' }

if ($env:KRISHIV_DRY_RUN -eq '1') {
    Write-Host "krishiv-install: dry run: would download $Base/$Artifact and $Base/SHA256SUMS, verify the checksum, and install $Dir\krishiv.exe"
    return
}

$Tmp = Join-Path ([IO.Path]::GetTempPath()) ("krishiv-install-" + [Guid]::NewGuid())
New-Item -ItemType Directory -Path $Tmp | Out-Null
try {
    Write-Host "krishiv-install: downloading $Artifact"
    try {
        Invoke-WebRequest -UseBasicParsing -Uri "$Base/$Artifact" -OutFile (Join-Path $Tmp $Artifact)
        Invoke-WebRequest -UseBasicParsing -Uri "$Base/SHA256SUMS" -OutFile (Join-Path $Tmp 'SHA256SUMS')
    } catch {
        throw "krishiv-install: could not download from $Base (does this release have a Windows build?): $_"
    }

    $want = $null
    foreach ($line in Get-Content -LiteralPath (Join-Path $Tmp 'SHA256SUMS')) {
        $parts = $line -split '\s+', 2
        if ($parts.Count -eq 2 -and $parts[1].TrimStart('*') -eq $Artifact) { $want = $parts[0]; break }
    }
    if (-not $want) { throw "krishiv-install: SHA256SUMS has no entry for $Artifact" }
    $got = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $Tmp $Artifact)).Hash.ToLower()
    if ($want.ToLower() -ne $got) { throw "krishiv-install: checksum mismatch for $Artifact (expected $want, got $got); nothing installed" }
    Write-Host 'krishiv-install: checksum ok'

    # A full path, taken literally from here on: the directory may hold brackets, and the .NET calls do
    # not follow PowerShell's current directory.
    $Dir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Dir)
    [IO.Directory]::CreateDirectory($Dir) | Out-Null
    # Stage inside the target directory (so the final step is a rename on one volume) and run the new
    # file there: a build that does not start must not replace a working install (as install.sh does).
    $Target = Join-Path $Dir 'krishiv.exe'
    $Run = [Guid]::NewGuid().ToString('N')
    $Staged = Join-Path $Dir ".krishiv-$Run.new.exe"
    $Old = Join-Path $Dir ".krishiv-$Run.old.exe"
    $Installed = $false
    try {
        Copy-Item -LiteralPath (Join-Path $Tmp $Artifact) -Destination $Staged
        $ver = & $Staged --version
        if ($LASTEXITCODE -ne 0) { throw "krishiv-install: the downloaded binary does not run; nothing installed" }
        # One call that replaces the program and keeps the old one as $Old: krishiv.exe is never missing.
        if (Test-Path -LiteralPath $Target) {
            try {
                [IO.File]::Replace($Staged, $Target, $Old)
                $Installed = $true
            } catch {
                Write-Host "krishiv-install: could not replace $Target in one step, renaming it aside: $_"
            }
        }
        if (-not $Installed) {
            # Windows does not overwrite a running program but does rename it, so move the old one aside.
            if (Test-Path -LiteralPath $Target) { Move-Item -LiteralPath $Target -Destination $Old }
            try {
                Move-Item -LiteralPath $Staged -Destination $Target
                $Installed = $true
            } catch {
                if (Test-Path -LiteralPath $Old) { Move-Item -LiteralPath $Old -Destination $Target }
                throw "krishiv-install: could not replace $Target; the earlier install is unchanged: $_"
            }
        }
    } finally {
        # A stop between two renames leaves only the old program: put it back.
        if (-not $Installed -and (Test-Path -LiteralPath $Old) -and -not (Test-Path -LiteralPath $Target)) {
            Move-Item -LiteralPath $Old -Destination $Target
        }
        Remove-Item -LiteralPath $Staged -Force -ErrorAction SilentlyContinue
        # Never delete the old program unless the new one is in place.
        if ($Installed -and (Test-Path -LiteralPath $Old)) {
            Remove-Item -LiteralPath $Old -Force -ErrorAction SilentlyContinue
            if (Test-Path -LiteralPath $Old) { Write-Host "krishiv-install: the old program is still running; delete $Old later" }
        }
    }
    Write-Host "krishiv-install: installed $Target ($ver)"
    if (($env:PATH -split ';') -notcontains $Dir) { Write-Host "krishiv-install: add it to your PATH:  `$env:PATH = `"$Dir;`$env:PATH`"" }
} finally {
    Remove-Item -LiteralPath $Tmp -Recurse -Force -ErrorAction SilentlyContinue
}
