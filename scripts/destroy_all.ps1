<#
.SYNOPSIS
    Xóa sạch toàn bộ tài nguyên AWS CDK và force-delete 2 Secrets Manager để lần sau redeploy không bị lỗi trùng tên.
.EXAMPLE
    .\scripts\destroy_all.ps1
#>

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$InfraDir = Join-Path $RepoRoot "infra"
$Region = "ap-southeast-1"

Write-Host "==> [1/3] Xóa toàn bộ 7 AWS CDK Stacks..." -ForegroundColor Yellow
Push-Location $InfraDir
try {
    cdk destroy --all --force
} finally {
    Pop-Location
}

# Windows PowerShell 5.1 coi stderr của lệnh native (aws) là lỗi dừng khi ErrorActionPreference="Stop"
# -> tạm chuyển sang "Continue" cho 2 bước dọn dẹp tùy chọn bên dưới
$ErrorActionPreference = "Continue"

Write-Host "`n==> [2/3] Force-delete 2 Secrets Manager (tránh lỗi Scheduled for deletion khi redeploy)..." -ForegroundColor Yellow
$Secrets = @("dev/src/t24_mysql", "dev/olap/dwh_postgres")
foreach ($s in $Secrets) {
    Write-Host "    Đang xóa vĩnh viễn secret: $s"
    aws secretsmanager delete-secret `
        --secret-id $s `
        --force-delete-without-recovery `
        --region $Region *> $null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "    [OK] Đã xóa vĩnh viễn $s" -ForegroundColor Green
    } else {
        Write-Host "    [SKIP] Secret $s không tồn tại hoặc đã bị xóa trước đó." -ForegroundColor DarkGray
    }
}

Write-Host "`n==> [3/3] Xóa Glue Data Catalog databases (tránh lỗi S3 404 metadata Iceberg cũ khi redeploy)..." -ForegroundColor Yellow
$GlueDbs = @("staging_db", "raw_db")
foreach ($db in $GlueDbs) {
    Write-Host "    Đang xóa Glue Database: $db"
    aws glue delete-database --name $db --region $Region *> $null
    if ($LASTEXITCODE -eq 0) {
        Write-Host "    [OK] Đã xóa Glue Database $db" -ForegroundColor Green
    } else {
        Write-Host "    [SKIP] Glue Database $db không tồn tại." -ForegroundColor DarkGray
    }
}

Write-Host "`n[HOÀN TẤT] Đã dọn sạch toàn bộ tài nguyên AWS! Lần sau chỉ cần chạy .\scripts\deploy_all.ps1 để dựng lại." -ForegroundColor Green
