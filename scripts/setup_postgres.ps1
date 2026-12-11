<#
  Buoc 1 + Buoc 3 cua tai lieu: cau hinh PostgreSQL tren may chinh va tao CSDL nguon.
  - ALTER SYSTEM wal_level = logical, listen_addresses = '*'
  - Them quy tac pg_hba.conf cho dai IP cua Docker (192.168.65.0/24, 172.16.0.0/12)
  - Khoi dong lai dich vu PostgreSQL
  - Chay sql/01_source_setup.sql (phan A tren DB postgres, phan B tren DB bank_source),
    mat khau cdc_user / bank_app lay tu .env (file SQL goc giu nguyen placeholder).

  Yeu cau: chay PowerShell bang "Run as Administrator", va da dien PG_SUPERUSER_PASSWORD trong .env.
  Chay lai nhieu lan an toan (bo qua buoc da lam).
#>
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

# ---- doc .env
$envMap = @{}
Get-Content -LiteralPath "$root\.env" -Encoding UTF8 | Where-Object { $_ -match '^\s*[A-Za-z_][A-Za-z0-9_]*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2; $envMap[$k.Trim()] = $v.Trim()
}
if (-not $envMap["PG_SUPERUSER_PASSWORD"]) { throw "Chua dien PG_SUPERUSER_PASSWORD trong .env" }

$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin) { throw "Hay chay script nay bang PowerShell 'Run as Administrator'." }

$svc = Get-Service postgresql-x64-* | Sort-Object Name -Descending | Select-Object -First 1
$ver = $svc.Name -replace 'postgresql-x64-', ''
$pgHome = "C:\Program Files\PostgreSQL\$ver"
$psql = "$pgHome\bin\psql.exe"
$hba = "$pgHome\data\pg_hba.conf"
$env:PGPASSWORD = $envMap["PG_SUPERUSER_PASSWORD"]
$env:PGCLIENTENCODING = "UTF8"
$su = $envMap["PG_SUPERUSER"]; if (-not $su) { $su = "postgres" }

function Invoke-Psql([string]$db, [string]$sql) {
    $tmp = [IO.Path]::GetTempFileName()
    [IO.File]::WriteAllText($tmp, $sql, (New-Object System.Text.UTF8Encoding($false)))
    try {
        & $psql -h localhost -U $su -d $db -v ON_ERROR_STOP=1 -X -q -f $tmp
        if ($LASTEXITCODE -ne 0) { throw "psql loi (DB $db)" }
    } finally { Remove-Item $tmp -Force }
}
function Get-PsqlValue([string]$db, [string]$sql) {
    $out = & $psql -h localhost -U $su -d $db -X -t -A -c $sql
    if ($LASTEXITCODE -ne 0) { throw "psql loi: $sql" }
    return ($out | Out-String).Trim()
}

Write-Host "== PostgreSQL $ver ($($svc.Name))"

# ---- 1. wal_level + listen_addresses
$needRestart = $false
if ((Get-PsqlValue postgres "SHOW wal_level") -ne "logical") {
    Invoke-Psql postgres "ALTER SYSTEM SET wal_level = logical;"; $needRestart = $true
}
if ((Get-PsqlValue postgres "SHOW listen_addresses") -ne "*") {
    Invoke-Psql postgres "ALTER SYSTEM SET listen_addresses = '*';"; $needRestart = $true
}

# ---- 2. pg_hba.conf cho Docker
$hbaText = Get-Content -LiteralPath $hba -Raw
if ($hbaText -notmatch '192\.168\.65\.0/24') {
    Copy-Item $hba "$hba.bak_$(Get-Date -Format yyyyMMddHHmmss)"
    $rules = @"

# Docker Desktop (Windows/macOS): host.docker.internal = 192.168.65.x
host    all            all    192.168.65.0/24    scram-sha-256
host    replication    all    192.168.65.0/24    scram-sha-256
# Docker tren Linux / mang bridge cua compose
host    all            all    172.16.0.0/12      scram-sha-256
host    replication    all    172.16.0.0/12      scram-sha-256
"@
    Add-Content -LiteralPath $hba -Value $rules -Encoding ascii
    Write-Host "Da them quy tac Docker vao pg_hba.conf"
}

# ---- 3. Khoi dong lai dich vu (hoac reload)
if ($needRestart) {
    Write-Host "Khoi dong lai $($svc.Name) ..."
    Restart-Service $svc.Name -Force
    Start-Sleep -Seconds 3
} else {
    Get-PsqlValue postgres "SELECT pg_reload_conf()" | Out-Null
}
Write-Host ("wal_level = " + (Get-PsqlValue postgres "SHOW wal_level"))

# ---- 4. Tao CSDL nguon tu sql/01_source_setup.sql
$sql = Get-Content -LiteralPath "$root\sql\01_source_setup.sql" -Raw -Encoding UTF8
$sql = $sql.Replace("__CDC_DB_PASSWORD__", $envMap["CDC_DB_PASSWORD"]).Replace("__APP_DB_PASSWORD__", $envMap["APP_DB_PASSWORD"])
$parts = $sql -split '(?m)^-- =+ PHAN B'
if ($parts.Count -ne 2) { throw "Khong tach duoc PHAN A / PHAN B trong file SQL" }

if ((Get-PsqlValue postgres "SELECT count(*) FROM pg_database WHERE datname='bank_source'") -eq "0") {
    Write-Host "Chay PHAN A (DB postgres) ..."
    Invoke-Psql postgres $parts[0]
} else {
    Write-Host "DB bank_source da ton tai -> bo qua PHAN A, cap nhat lai mat khau user theo .env"
    Invoke-Psql postgres ("ALTER ROLE cdc_user WITH PASSWORD '{0}'; ALTER ROLE bank_app WITH PASSWORD '{1}';" -f $envMap["CDC_DB_PASSWORD"], $envMap["APP_DB_PASSWORD"])
}

if ((Get-PsqlValue bank_source "SELECT count(*) FROM pg_tables WHERE schemaname='public' AND tablename='accounts'") -eq "0") {
    Write-Host "Chay PHAN B (DB bank_source) ..."
    Invoke-Psql bank_source ("-- PHAN B" + $parts[1])
} else {
    Write-Host "Bang nguon da ton tai -> bo qua PHAN B"
}

# ---- 5. Kiem tra (muc 5.2 cua tai lieu)
Write-Host "`n== Kiem tra"
& $psql -h localhost -U $su -d bank_source -X -c "SELECT version();" -c "SHOW wal_level;" -c "SHOW max_slot_wal_keep_size;" `
    -c "SELECT tablename FROM pg_publication_tables WHERE pubname = 'dbz_pub';" `
    -c "SELECT rolname, rolreplication FROM pg_roles WHERE rolname IN ('cdc_user','bank_app');"
Remove-Item Env:PGPASSWORD
Write-Host "`nHOAN TAT cau hinh PostgreSQL."
