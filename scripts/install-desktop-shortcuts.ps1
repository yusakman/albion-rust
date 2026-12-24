# Builds the self-capturing desktop binaries (if missing) and creates Desktop
# shortcuts for the full (`desktop`) and lightweight (`desktop-lite`) builds.
#
#   .\scripts\install-desktop-shortcuts.ps1
#   .\scripts\install-desktop-shortcuts.ps1 -Build
#
# The full build outputs target\release\albion-rust.exe; desktop-lite outputs
# target\release-lite\release\albion-rust.exe so both shortcuts can coexist.
# Requires the Npcap SDK for the `live` feature (see setup-npcap-env.ps1).

param(
    [switch]$Build,
    [string]$DesktopDir
)

$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$icon = Join-Path $repoRoot 'crates\albion-rust-app\assets\albion-rust.ico'
$fullExe = Join-Path $repoRoot 'target\release\albion-rust.exe'
$liteExe = Join-Path $repoRoot 'target\release-lite\release\albion-rust.exe'

if (-not $DesktopDir) {
    $DesktopDir = [Environment]::GetFolderPath('Desktop')
}

if (-not (Test-Path $icon)) {
    throw "icon not found: $icon"
}

function Build-App([string]$Features, [string]$TargetDir) {
    Push-Location $repoRoot
    try {
        $args = @('build', '--release', '-p', 'albion-rust-app', '--features', $Features)
        if ($TargetDir) { $args += @('--target-dir', $TargetDir) }
        & cargo @args
        if ($LASTEXITCODE -ne 0) { throw "cargo build failed ($Features)" }
    } finally {
        Pop-Location
    }
}

if ($Build) {
    if (-not $env:LIB) {
        $sdk = Join-Path $repoRoot 'scripts\setup-npcap-env.ps1'
        Write-Warning 'LIB is not set; the live feature may fail to link. Run . .\scripts\setup-npcap-env.ps1 first.'
    }
    Build-App 'desktop' ''
    Build-App 'desktop-lite' (Join-Path $repoRoot 'target\release-lite')
} else {
    if (-not (Test-Path $fullExe)) { Write-Warning "full build missing: $fullExe (re-run with -Build)" }
    if (-not (Test-Path $liteExe)) { Write-Warning "lite build missing: $liteExe (re-run with -Build)" }
}

$shell = New-Object -ComObject WScript.Shell

function New-Shortcut([string]$Path, [string]$Target, [string]$Arguments, [string]$Description) {
    $lnk = $shell.CreateShortcut($Path)
    $lnk.TargetPath = $Target
    $lnk.Arguments = $Arguments
    $lnk.WorkingDirectory = $repoRoot
    $lnk.IconLocation = "$icon,0"
    $lnk.Description = $Description
    $lnk.Save()
}

$fullLnk = Join-Path $DesktopDir 'Albion Rust.lnk'
$liteLnk = Join-Path $DesktopDir 'Albion Rust (Lite).lnk'

New-Shortcut $fullLnk $fullExe 'ui' 'Albion Rust desktop view (egui)'
New-Shortcut $liteLnk $liteExe 'ui' 'Albion Rust desktop view (lite: no icon/name fetching)'

Write-Host "created: $fullLnk -> $fullExe"
Write-Host "created: $liteLnk -> $liteExe"
