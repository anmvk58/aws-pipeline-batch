<#
.SYNOPSIS
    Deploy lại toàn bộ hạ tầng AWS CDK + seed DynamoDB + seed RDS MySQL + bật cờ READY trong 1 lệnh duy nhất.
.EXAMPLE
    .\scripts\deploy_all.ps1
#>

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$InfraDir = Join-Path $RepoRoot "infra"
$LayerDir = Join-Path $RepoRoot "lambdas\layers\pymysql\python"

Write-Host "==> [1/6] Lấy IP public hiện tại của máy..." -ForegroundColor Cyan
$MyIp = (Invoke-RestMethod "https://checkip.amazonaws.com").Trim()
Write-Host "    IP hiện tại: $MyIp/32"

Write-Host "`n==> [2/6] Kiểm tra Lambda Layer pymysql..." -ForegroundColor Cyan
if (-not (Test-Path (Join-Path $LayerDir "pymysql"))) {
    New-Item -ItemType Directory -Force -Path $LayerDir | Out-Null
    pip install pymysql -t $LayerDir
} else {
    Write-Host "    Đã có sẵn pymysql layer."
}

Write-Host "`n==> [3/6] Deploy toàn bộ 7 AWS CDK Stacks..." -ForegroundColor Cyan
Push-Location $InfraDir
try {
    cdk deploy --all --require-approval never -c "my_ip=$MyIp/32"
} finally {
    Pop-Location
}

Write-Host "`n==> [4/6] Seed cấu hình lên DynamoDB (etl_pipelines + etl_job_config)..." -ForegroundColor Cyan
python (Join-Path $RepoRoot "scripts\seed_dynamodb.py")

Write-Host "`n==> [5/6] Seed 1,000 bản ghi vào RDS MySQL (t24.sale_transactions) & bật cờ READY ngày T-1..." -ForegroundColor Cyan
python (Join-Path $RepoRoot "scripts\seed_rds_mysql.py") --truncate

$Yesterday = (Get-Date).AddDays(-1).ToString("yyyyMMdd")
python (Join-Path $RepoRoot "scripts\seed_ready_flag.py") `
    --ready-key "CORE_T24_SALE_TRANSACTION_READY" `
    --business-date $Yesterday

Write-Host "`n==> [6/6] Khởi tạo sẵn bảng tổng hợp OLAP (public.mart_customer_daily_sales) trên PostgreSQL..." -ForegroundColor Cyan
python (Join-Path $RepoRoot "scripts\init_olap_tables.py")

Write-Host "`n[HOÀN TẤT] Hệ thống đã sẵn sàng! Bạn có thể mở Dashboard (python scripts\olap_dashboard.py) rồi test Lambda Planner -> Dispatcher cho ngày $Yesterday." -ForegroundColor Green
