param([switch]$VerifyOnly)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$release = Get-Content -LiteralPath (Join-Path $projectRoot 'docs/toolchain.json') -Raw -Encoding UTF8 | ConvertFrom-Json
$platform = 'x86_64-windows'
if (-not [Environment]::Is64BitProcess -or $env:PROCESSOR_ARCHITECTURE -ne 'AMD64') {
    throw 'This bootstrap script supports Windows x64. Other platform archives are listed in docs/toolchain.json.'
}
$toolRoot = Join-Path $projectRoot 'tools/latest'
$zigPath = Join-Path $toolRoot ("zig-$platform-" + $release.version + '/zig.exe')
if (-not (Test-Path -LiteralPath $zigPath)) {
    if ($VerifyOnly) { throw "Zig is missing: $zigPath" }
    New-Item -ItemType Directory -Path $toolRoot -Force | Out-Null
    $archive = Join-Path $projectRoot ("tools/zig-$platform-" + $release.version + '.zip')
    Invoke-WebRequest -Uri $release.$platform.tarball -OutFile $archive -UseBasicParsing
    $actualHash = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actualHash -ne $release.$platform.shasum) { throw 'Official Zig archive SHA256 mismatch' }
    & tar.exe -xf $archive -C $toolRoot
    if ($LASTEXITCODE -ne 0) { throw 'Zig archive extraction failed' }
}
$actualVersion = & $zigPath version
if ($LASTEXITCODE -ne 0 -or $actualVersion -ne $release.version) { throw "Unexpected Zig version: $actualVersion" }
Write-Output $zigPath
