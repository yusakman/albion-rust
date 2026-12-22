# Locates the Npcap SDK and sets $env:LIB so `cargo build --features live` can
# link `wpcap.lib`. Wireshark's bundled Npcap does NOT include the SDK; the SDK
# (headers + import library) is a separate download from https://npcap.com/#download.
#
# Dot-source so the environment change persists in your shell:
#   . .\scripts\setup-npcap-env.ps1
#   . .\scripts\setup-npcap-env.ps1 -SdkRoot C:\npcap-sdk-1.15
#
# Then: cargo run -p albion-rust-app --features live -- devices

param(
    [string]$SdkRoot
)

$ErrorActionPreference = 'Stop'

function Find-NpcapSdk {
    if ($SdkRoot) { return $SdkRoot }

    $candidates = @()
    $candidates += Get-Item "$env:USERPROFILE\Downloads\npcap-sdk-*" -ErrorAction SilentlyContinue
    $candidates += Get-Item "$env:USERPROFILE\npcap-sdk-*" -ErrorAction SilentlyContinue
    $candidates += Get-Item "C:\npcap-sdk-*" -ErrorAction SilentlyContinue
    $candidates += Get-Item "C:\Program Files\npcap-sdk*" -ErrorAction SilentlyContinue

    foreach ($c in $candidates) {
        if (Test-Path (Join-Path $c.FullName 'Lib\x64\wpcap.lib')) {
            return $c.FullName
        }
    }
    return $null
}

$root = Find-NpcapSdk
if (-not $root) {
    Write-Error @"
Npcap SDK not found. Download it from https://npcap.com/#download (the SDK, not
just the Npcap driver/Wireshark bundle), extract it, then re-run:

    . .\scripts\setup-npcap-env.ps1 -SdkRoot C:\path\to\npcap-sdk-1.15

Expect <root>\Lib\x64\wpcap.lib and <root>\Include\pcap\*.h to exist.
"@
}

$libDir = Join-Path $root 'Lib\x64'
$lib = Join-Path $libDir 'wpcap.lib'
if (-not (Test-Path $lib)) {
    Write-Error "expected import library not found: $lib"
}

$env:LIB = if ($env:LIB) { "$libDir;$env:LIB" } else { $libDir }
Write-Host "Npcap SDK: $root"
Write-Host "LIB prepended with: $libDir"

$dll = Test-Path 'C:\Windows\System32\Npcap\wpcap.dll'
if (-not $dll) {
    Write-Warning "Npcap runtime not detected (C:\Windows\System32\Npcap\wpcap.dll). Install it from https://npcap.com before running live capture."
}
