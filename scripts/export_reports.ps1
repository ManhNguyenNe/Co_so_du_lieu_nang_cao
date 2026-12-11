<#
  Xuat bang Delta ra CSV vao thu muc exports\<thoi gian>\ cua project (mo bang Excel / DBeaver).
    .\scripts\export_reports.ps1              # mac dinh: Gold (phien ban da duyet)
    .\scripts\export_reports.ps1 silver
    .\scripts\export_reports.ps1 all
    .\scripts\export_reports.ps1 silver/fact_transfer
#>
param([string]$Target = "gold")
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$dest = Join-Path $root "exports\$stamp"
$tmp = "/tmp/exports_$stamp"

docker exec airflow python /opt/pipeline/tools/view_delta.py export $Target --out $tmp
if ($LASTEXITCODE -ne 0) { throw "Xuat that bai" }
New-Item -ItemType Directory -Force (Join-Path $root "exports") | Out-Null
docker cp "airflow:$tmp" $dest | Out-Null
docker exec airflow rm -rf $tmp
Write-Host "`nDa xuat vao: $dest"
Get-ChildItem $dest | Format-Table Name, @{n = "KB"; e = { [math]::Round($_.Length / 1KB, 1) } }
