# AWS Metadata-Driven ETL Data Pipeline Demo

Dự án demo xây dựng hệ thống **Data Lakehouse & ETL Pipeline hướng Metadata (Metadata-Driven)** trên AWS, triển khai hoàn toàn bằng **AWS CDK (Python)**.

Hệ thống trích xuất dữ liệu từ nguồn OLTP (RDS MySQL), lưu trữ qua các tầng **Raw (S3 Parquet)** → **Staging (Apache Iceberg trên AWS Glue Catalog)** → **OLAP Data Mart (RDS PostgreSQL)**, được điều phối tự động bằng **DynamoDB + AWS Lambda + Step Functions + EventBridge**.

---

## Kiến trúc tổng quan

```mermaid
flowchart LR
    subgraph Source["Nguồn dữ liệu (OLTP)"]
        MySQL[(RDS MySQL\nt24.sale_transactions\n& Ready Flags)]
    end

    subgraph Orchestration["Điều phối (Metadata-Driven)"]
        EB[EventBridge Rules]
        Planner[Lambda Planner]
        DDB[(DynamoDB\netl_pipelines\netl_job_config\netl_job_log)]
        Dispatcher[Lambda Dispatcher\nFIFO + Max Concurrency]
        SFN[Child Step Function\nSequential Stages]
    end

    subgraph ETL["Xử lý & Lưu trữ (Lakehouse)"]
        G1[Glue Job 01_RAW\nrds_to_raw.py]
        S3Raw[(S3 Raw\nParquet)]
        G2[Glue Job 02_STAGING\nraw_to_iceberg.py]
        S3Stg[(S3 Staging\nApache Iceberg)]
        G3[Glue Job 03_OLAP\niceberg_to_olap.py]
        PG[(RDS PostgreSQL\nmart_customer_daily_sales)]
    end

    EB --> Planner
    Planner -->|Check schedule & ready flag| MySQL
    Planner -->|Enqueue QUEUED| DDB
    EB --> Dispatcher
    Dispatcher -->|Poll FIFO slots| DDB
    Dispatcher -->|Start execution| SFN
    SFN -->|Read stages| DDB
    SFN --> G1 --> S3Raw --> G2 --> S3Stg --> G3 --> PG
    MySQL -->|JDBC| G1
    SFN -.->|Completion event| EB
```

---

## Các thành phần chính

### 1. Hạ tầng AWS CDK (`infra/`)
Gồm 7 CDK Stacks được khai báo trong `infra/app.py`:
- **`network-stack`**: VPC, Subnets, NAT/Endpoints cho RDS, Glue và Lambda.
- **`rds-stack`**: RDS MySQL đóng vai trò hệ thống nguồn (`t24.sale_transactions`) kèm secret `dev/src/t24_mysql`.
- **`olap-stack`**: RDS PostgreSQL đóng vai trò Data Warehouse / OLAP (`public.mart_customer_daily_sales`) kèm secret `dev/olap/dwh_postgres`.
- **`dynamodb-stack`**: 3 bảng metadata & điều phối:
  - `etl_pipelines`: Khai báo danh sách pipeline, lịch `schedule_cron`, `date_offset_days`, `ready_check_key`.
  - `etl_job_config`: Cấu hình động cho từng stage (`01_RAW`, `02_STAGING`, `03_OLAP`) theo từng `pipeline_id`.
  - `etl_job_log`: Hàng đợi FIFO (`active-queue-index` Sparse GSI) và lịch sử thực thi (có TTL).
- **`s3-stack`**: Các bucket S3 cho tầng Raw (`pipeline-data-aws-raw`) và Staging Iceberg (`pipeline-data-aws-staging`).
- **`glue-stack`**: 3 AWS Glue PySpark Jobs (`glue-rds-to-raw`, `glue-raw-to-iceberg`, `glue-iceberg-to-olap`) và Glue Catalog database `staging_db`.
- **`orchestration-stack`**: Lambda Planner, Lambda Dispatcher, Child Step Function và các EventBridge Rules.

### 2. Luồng điều phối (Orchestration)
1. **Lambda Planner** (`lambdas/planner/handler.py`): Quét bảng `etl_pipelines`, kiểm tra lịch `schedule_cron` và cờ sẵn sàng (`etl_source_ready_flags`) trong MySQL, sau đó ghi bản ghi `QUEUED` vào `etl_job_log` (đảm bảo idempotency theo `pipeline_id#business_date`).
2. **Lambda Dispatcher** (`lambdas/dispatcher/handler.py`): Đếm số job đang `RUNNING`, lấy tối đa `MAX_CONCURRENCY` (mặc định `3`) job `QUEUED` theo thứ tự FIFO (`enqueued_at`) và kích hoạt **Child Step Function**. Khi Step Function hoàn thành, EventBridge gọi lại Dispatcher để giải phóng slot và chạy tiếp job kế tiếp.
3. **Child Step Function**: Truy vấn danh sách stage từ `etl_job_config` và chạy tuần tự (`MaxConcurrency = 1`) từng Glue Job (`01_RAW` → `02_STAGING` → `03_OLAP`).

---

## Cấu trúc thư mục

```text
demo-pipeline-aws/
├── config/
│   ├── pipelines.json           # Metadata cấu hình pipeline mẫu
│   └── job_configs.json         # Cấu hình động cho 3 stage Glue
├── docs/
│   └── pipeline_slides.html     # Slide trình bày kiến trúc pipeline
├── glue_jobs/
│   ├── rds_to_raw.py            # Stage 01: RDS MySQL -> S3 Raw (Parquet)
│   ├── raw_to_iceberg.py        # Stage 02: S3 Raw -> S3 Staging (Iceberg Merge)
│   └── iceberg_to_olap.py       # Stage 03: Iceberg -> RDS PostgreSQL (Upsert)
├── infra/
│   ├── app.py                   # Entry point AWS CDK
│   ├── cdk.json
│   ├── requirements.txt         # Thư viện Python cho CDK & scripts
│   └── stacks/                  # 7 AWS CDK Stacks
├── lambdas/
│   ├── planner/handler.py       # Lambda Planner
│   ├── dispatcher/handler.py    # Lambda Dispatcher
│   └── layers/pymysql/          # Lambda Layer pymysql (tự tạo khi deploy)
└── scripts/
    ├── deploy_all.ps1           # Script triển khai, seed dữ liệu & khởi tạo bảng OLAP
    ├── destroy_all.ps1          # Script xóa sạch tài nguyên AWS, Secrets & Glue DB
    ├── seed_dynamodb.py         # Nạp config từ config/*.json lên DynamoDB
    ├── seed_rds_mysql.py        # Tạo dữ liệu mẫu trong RDS MySQL
    ├── seed_ready_flag.py       # Bật cờ READY cho ngày nghiệp vụ
    ├── init_olap_tables.py      # Tạo sẵn bảng public.mart_customer_daily_sales trên PostgreSQL
    └── olap_dashboard.py        # Web Dashboard Light Theme (Báo cáo OLAP & Giao dịch nguồn MySQL)
```

---

## Yêu cầu chuẩn bị

- **Python** 3.11+
- **Node.js** 18+ & **AWS CDK CLI** (`npm install -g aws-cdk`)
- **AWS CLI** đã cấu hình credentials (`aws configure`) với quyền triển khai CloudFormation/CDK ở region `ap-southeast-1`
- Đã bootstrap CDK cho tài khoản/region (nếu chưa chạy lần nào):
  ```powershell
  cdk bootstrap
  ```

Cài đặt thư viện Python:
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r infra\requirements.txt
```

---

## Triển khai nhanh (Quick Start)

Chạy duy nhất 1 lệnh PowerShell để tự động lấy IP máy hiện tại (mở Security Group cho RDS), cài Lambda Layer `pymysql`, deploy toàn bộ 7 CDK Stacks, nạp cấu hình DynamoDB, seed 1,000 bản ghi vào RDS MySQL, bật cờ READY cho ngày `T-1` và tạo sẵn bảng tổng hợp OLAP (`public.mart_customer_daily_sales`) trên PostgreSQL:

```powershell
.\scripts\deploy_all.ps1
```

---

## Dashboard demo & đối chiếu dữ liệu

Chạy Web Dashboard Light Theme để theo dõi kết quả tổng hợp trước & sau khi chạy ETL Pipeline (tự động lấy credentials PostgreSQL & MySQL từ AWS Secrets Manager):

```powershell
python scripts\olap_dashboard.py
```

Dashboard chạy tại `http://127.0.0.1:8501` gồm 2 tab:
- **Báo cáo OLAP (PostgreSQL)**: Hiển thị KPI, Top 10 khách hàng theo doanh thu và bảng chi tiết từ `public.mart_customer_daily_sales`. Mặc định chọn ngày `T-1` trên Datepicker, phân biệt rõ trạng thái **Chưa có dữ liệu báo cáo (`—`)** với **Có dữ liệu nhưng kết quả = 0 (`0 ₫`)**. Bấm trực tiếp vào mã `CUST-xxx` để nhảy sang tab nguồn đối chiếu.
- **Giao dịch nguồn (MySQL)**: Truy vấn trực tiếp `t24.sale_transactions` theo ngày giao dịch và bộ lọc `Customer ID` để đối chiếu từng giao dịch gốc với kết quả tổng hợp OLAP.

*(Nếu muốn xóa trắng bảng OLAP để demo lại từ đầu trước khi chạy pipeline, chạy `python scripts\init_olap_tables.py --truncate`.)*

---

## Kiểm thử & chạy thủ công (Manual / Backfill)

Bạn có thể kích hoạt trực tiếp **Lambda Planner** trên AWS Console hoặc AWS CLI với payload tùy chọn:

- **Chạy theo lịch tự động (giống EventBridge):**
  ```json
  {}
  ```
- **Chạy thủ công / Backfill cho một ngày nghiệp vụ cụ thể:**
  ```json
  {
    "business_date": "20261226",
    "force_schedule": true,
    "pipeline_id": "PIPE|CORE_T24|SALE_TRANSACTION"
  }
  ```
  *(Có thể thêm `"skip_ready_check": true` nếu muốn bỏ qua kiểm tra cờ sẵn sàng trên MySQL.)*

---

## Dọn dẹp tài nguyên

Để tránh phát sinh chi phí AWS (RDS, NAT Gateway, v.v.), chạy script sau để xóa toàn bộ 7 CDK Stacks và force-delete 2 Secrets Manager:

```powershell
.\scripts\destroy_all.ps1
```
