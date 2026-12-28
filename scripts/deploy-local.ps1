[CmdletBinding()]
param(
    [string]$Share = '\\homeassistant\addons\local',
    [string]$Remote = 'root@homeassistant.local',
    [int]$Port = 1337,
    [string]$Identity = (Join-Path $env:USERPROFILE '.ssh/ha_codex'),
    [switch]$CopyOnly
)

$ErrorActionPreference = 'Stop'
$source = Join-Path (Split-Path $PSScriptRoot -Parent) 'golmar_mqtt'
$destination = Join-Path $Share 'golmar_mqtt'
$modules = Join-Path $destination 'golmar'
if (!(Test-Path -LiteralPath $Share -PathType Container)) {
    throw 'Home Assistant local add-on share is unavailable.'
}
New-Item -ItemType Directory -Force -Path $modules | Out-Null
foreach ($file in 'config.yaml', 'Dockerfile', '.dockerignore', 'bridge.py', 'DOCS.md') {
    Copy-Item -LiteralPath (Join-Path $source $file) -Destination $destination -Force
}
Get-ChildItem -LiteralPath (Join-Path $source 'golmar') -Filter '*.py' -File |
    Copy-Item -Destination $modules -Force

if (!$CopyOnly) {
    $command = '(ha store reload || ha store reload) && (ha addons update local_golmar_mqtt || ha addons rebuild local_golmar_mqtt) && ha addons restart local_golmar_mqtt'
    & ssh -o BatchMode=yes -p $Port -i $Identity $Remote $command
    if ($LASTEXITCODE -ne 0) {
        throw 'Home Assistant deployment failed. Check the Supervisor log.'
    }
}
