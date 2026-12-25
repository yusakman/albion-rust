# Stages a portable Albion Rust folder for a non-developer Windows machine.
#
#   .\scripts\package-portable.ps1 -Exe target\release\albion-rust.exe -OutDir dist -Version 0.1.0
#
# Copies the exe and icon into -OutDir and writes README.txt beside them. The
# release workflow compresses the folder into a zip; run this locally to check
# the same layout before tagging.
#
# The `desktop` build links the Npcap SDK at compile time but only needs the
# Npcap *runtime* at run time. Live capture works after the partner installs
# the free Npcap runtime (https://npcap.com) once.

param(
    [Parameter(Mandatory = $true)]
    [string]$Exe,
    [Parameter(Mandatory = $true)]
    [string]$OutDir,
    [string]$Version = "",
    [string]$Icon = ""
)

$ErrorActionPreference = 'Stop'

$exePath = (Resolve-Path -LiteralPath $Exe).Path
$out = New-Item -ItemType Directory -Path $OutDir -Force

if (-not $Version) {
    $metadata = & $exePath --version 2>$null
    if ($LASTEXITCODE -eq 0 -and $metadata) {
        $Version = ($metadata -split '\s+')[1]
    } else {
        $Version = 'dev'
    }
}

Copy-Item -LiteralPath $exePath -Destination (Join-Path $out 'albion-rust.exe') -Force

if (-not $Icon) {
    $Icon = Join-Path (Split-Path -Parent $PSScriptRoot) 'crates\albion-rust-app\assets\albion-rust.ico'
}
if (Test-Path $Icon) {
    Copy-Item -LiteralPath $Icon -Destination (Join-Path $out 'albion-rust.ico') -Force
}

$lines = @(
    "Albion Rust $Version - portable Windows build",
    "================================================",
    "",
    "1. Extract this folder somewhere permanent (for example Documents\Albion Rust).",
    "2. Live capture needs the Npcap runtime once: https://npcap.com",
    '   (the free installer; leave "Install Npcap in WinPcap API-compatible Mode" unchecked).',
    "3. Double-click albion-rust.exe to open the window (no subcommand is needed).",
    "",
    "Capture starts from the window's Start capture button once Npcap is installed.",
    "The capture status line shows the adapter and packet count.",
    "",
    "Using the shared cloud",
    "-----------------------",
    '- In the window, tick "Shared cloud", type the shared password, then click',
    '  "Sync now" (or wait; it also syncs in the background every minute).',
    "- The password stays on this machine and is never logged or uploaded.",
    "- Shared cloud is off until you tick it and enter the password.",
    "",
    "Where data goes",
    "---------------",
    "  Config:  %APPDATA%\albion-rust\config.toml",
    "  Data:    %LOCALAPPDATA%\albion-rust\albion-rust.sqlite",
    "",
    "Notes",
    "-----",
    "- Capture is passive: it only listens on UDP port 5056. No input automation,",
    "  no memory access, no game modification.",
    '- If "packets 0", set the capture adapter in config.toml (see the project README).',
    "- If market orders are dropped, set Location override to your city id (for",
    "  example 4002 = Fort Sterling) in the window."
)

Set-Content -LiteralPath (Join-Path $out 'README.txt') -Value $lines -Encoding UTF8

Get-ChildItem -LiteralPath $out | Select-Object Name, Length
Write-Host "portable folder ready: $($out.FullName)"
