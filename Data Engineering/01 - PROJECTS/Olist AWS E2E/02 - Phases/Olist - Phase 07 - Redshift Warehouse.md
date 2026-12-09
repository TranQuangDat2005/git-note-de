---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 13
phase: 7
---

# 13. Phase 7 – Load vào Redshift Serverless

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 13.

> **Mục tiêu:** đưa Gold vào warehouse để phục vụ BI, theo pattern **COPY → staging → DELETE \+ INSERT trong 1 transaction**.

### 13.1. Vì sao pattern staging?

- `COPY` là cách nạp dữ liệu **nhanh nhất** vào Redshift (song song từ S3).  
- Nạp vào **staging** trước → nếu COPY lỗi giữa chừng, bảng `dw` không bị ảnh hưởng.  
- `DELETE` các tháng bị ảnh hưởng \+ `INSERT` từ staging **trong cùng transaction** → người dùng dashboard không bao giờ thấy trạng thái "đã xóa nhưng chưa nạp"; chạy lại cùng batch cho ra cùng kết quả (idempotent).

### 13.2. Tạo Redshift Serverless

Console → Amazon Redshift → **Redshift Serverless** → *Create workgroup*:

| Thiết lập | Giá trị | Ghi chú |
| :---- | :---- | :---- |
| Workgroup name | `olist-rs-wg` |  |
| Base capacity (RPU) | **Thấp nhất mà console cho phép** | Đủ cho dữ liệu vài triệu dòng; tiết kiệm chi phí |
| Network | Default VPC, chọn subnets mặc định, 1 security group riêng `olist-rs-sg` |  |
| Namespace | Create new: `olist-ns` |  |
| Database name | `dev` (mặc định) |  |
| Admin credentials | *Customize*: user `admin` \+ mật khẩu mạnh (hoặc để AWS quản lý trong Secrets Manager) |  |
| Associated IAM roles | **Create IAM role** → cho phép truy cập *Specific S3 buckets* → chọn bucket project → **Set as default** | Dùng cho `COPY ... IAM_ROLE default` |

Sau khi tạo:

1. **Usage limit:** Workgroup → *Limits* → *Manage usage limits* → đặt giới hạn RPU-hours (ví dụ theo ngày) \+ action *Alert* hoặc *Turn off user queries*.  
2. **Public access (chỉ cho môi trường học):** Workgroup → *Network and security* → Edit → bật **Publicly accessible**. Security group `olist-rs-sg` → Inbound rule: TCP **5439** từ **IP public của bạn** (không mở `0.0.0.0/0`).  
3. Ghi lại **Endpoint**: dạng `olist-rs-wg.<account_id>.ap-southeast-1.redshift-serverless.amazonaws.com:5439`.

### 13.3. Tạo schema & bảng (Query Editor v2)

Mở **Query editor v2** → kết nối `olist-rs-wg` bằng *Database user name and password* (`admin`).

> Thứ tự cột phải **khớp chính xác** thứ tự cột trong Parquet của Gold ([[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling|mục 10.6]]) vì COPY Parquet ánh xạ theo vị trí cột.

```sql
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dw;

-- ============ DIMENSIONS ============
CREATE TABLE dw.dim_date (
  date_key        INTEGER NOT NULL,
  date            DATE,
  year            INTEGER,
  quarter         INTEGER,
  month           INTEGER,
  month_name      VARCHAR(3),
  year_month      VARCHAR(7),
  day             INTEGER,
  day_of_week     INTEGER,
  day_name        VARCHAR(3),
  is_weekend      BOOLEAN,
  is_black_friday BOOLEAN,
  PRIMARY KEY (date_key)
) DISTSTYLE ALL SORTKEY (date_key);

CREATE TABLE dw.dim_product (
  product_id         VARCHAR(32) NOT NULL,
  category_pt        VARCHAR(100),
  category_en        VARCHAR(100),
  name_length        INTEGER,
  description_length INTEGER,
  photos_qty         INTEGER,
  weight_g           DOUBLE PRECISION,
  length_cm          DOUBLE PRECISION,
  height_cm          DOUBLE PRECISION,
  width_cm           DOUBLE PRECISION,
  volume_cm3         DOUBLE PRECISION,
  PRIMARY KEY (product_id)
) DISTSTYLE ALL;

CREATE TABLE dw.dim_seller (
  seller_id       VARCHAR(32) NOT NULL,
  zip_code_prefix VARCHAR(5),
  city            VARCHAR(100),
  state           VARCHAR(2),
  region          VARCHAR(3),
  lat             DOUBLE PRECISION,
  lng             DOUBLE PRECISION,
  PRIMARY KEY (seller_id)
) DISTSTYLE ALL;

CREATE TABLE dw.dim_customer (
  customer_sk        VARCHAR(32) NOT NULL,
  customer_unique_id VARCHAR(32),
  zip_code_prefix    VARCHAR(5),
  city               VARCHAR(100),
  state              VARCHAR(2),
  region             VARCHAR(3),
  lat                DOUBLE PRECISION,
  lng                DOUBLE PRECISION,
  valid_from         TIMESTAMP,
  valid_to           TIMESTAMP,
  is_current         BOOLEAN,
  PRIMARY KEY (customer_sk)
) DISTSTYLE AUTO;

-- ============ FACTS ============
CREATE TABLE dw.fact_orders (
  order_id           VARCHAR(32) NOT NULL,
  customer_sk        VARCHAR(32),
  customer_unique_id VARCHAR(32),
  order_status       VARCHAR(20),
  purchase_ts        TIMESTAMP,
  purchase_date_key  INTEGER,
  approved_ts        TIMESTAMP,
  carrier_ts         TIMESTAMP,
  delivered_ts       TIMESTAMP,
  estimated_date     DATE,
  approval_hours     DOUBLE PRECISION,
  handling_days      DOUBLE PRECISION,
  transit_days       DOUBLE PRECISION,
  delivery_days      DOUBLE PRECISION,
  delay_days         INTEGER,
  is_delivered       BOOLEAN,
  is_late            BOOLEAN,
  items_qty          INTEGER,
  sellers_qty        INTEGER,
  items_value        DECIMAL(12,2),
  freight_value      DECIMAL(12,2),
  order_value        DECIMAL(12,2),
  payment_type_main  VARCHAR(20),
  installments_max   INTEGER,
  payment_value      DECIMAL(12,2),
  review_score       INTEGER,
  has_review_comment BOOLEAN,
  PRIMARY KEY (order_id)
) DISTKEY (order_id) SORTKEY (purchase_date_key);

CREATE TABLE dw.fact_order_items (
  order_id          VARCHAR(32) NOT NULL,
  order_item_id     INTEGER NOT NULL,
  product_id        VARCHAR(32),
  seller_id         VARCHAR(32),
  customer_sk       VARCHAR(32),
  purchase_date_key INTEGER,
  order_status      VARCHAR(20),
  is_late           BOOLEAN,
  review_score      INTEGER,
  shipping_limit_ts TIMESTAMP,
  price             DECIMAL(12,2),
  freight_value     DECIMAL(12,2),
  item_total        DECIMAL(12,2)
) DISTKEY (order_id) SORTKEY (purchase_date_key);

CREATE TABLE dw.fact_payments (
  order_id             VARCHAR(32) NOT NULL,
  payment_sequential   INTEGER,
  payment_type         VARCHAR(20),
  payment_installments INTEGER,
  payment_value        DECIMAL(12,2),
  purchase_date_key    INTEGER
) DISTKEY (order_id) SORTKEY (purchase_date_key);

CREATE TABLE dw.fact_reviews (
  review_id               VARCHAR(32) NOT NULL,
  order_id                VARCHAR(32) NOT NULL,
  purchase_date_key       INTEGER,
  review_score            INTEGER,
  has_comment             BOOLEAN,
  review_comment_title    VARCHAR(500),
  review_comment_message  VARCHAR(2000),
  review_creation_date    TIMESTAMP,
  review_answer_timestamp TIMESTAMP,
  response_hours          DOUBLE PRECISION
) DISTKEY (order_id) SORTKEY (purchase_date_key);

-- ============ STAGING (cùng cấu trúc) ============
CREATE TABLE stg.fact_orders      (LIKE dw.fact_orders);
CREATE TABLE stg.fact_order_items (LIKE dw.fact_order_items);
CREATE TABLE stg.fact_payments    (LIKE dw.fact_payments);
CREATE TABLE stg.fact_reviews     (LIKE dw.fact_reviews);
```

**Giải thích lựa chọn DISTKEY / SORTKEY:**

| Lựa chọn | Lý do |
| :---- | :---- |
| Dim nhỏ `DISTSTYLE ALL` | Copy đầy đủ dim tới mọi node → join với fact không cần di chuyển dữ liệu |
| `dim_customer` `DISTSTYLE AUTO` | Có thể lên hàng triệu dòng; để Redshift tự chọn |
| Các fact `DISTKEY(order_id)` | Các fact cùng `order_id` nằm cùng slice → join `fact_orders` ↔ `fact_order_items` không cần shuffle |
| `SORTKEY(purchase_date_key)` | Dashboard luôn lọc theo thời gian → Redshift bỏ qua block không liên quan (zone maps) |
| `PRIMARY KEY` | Redshift **không enforce** PK, chỉ dùng làm gợi ý cho optimizer → tính unique phải được đảm bảo bởi pipeline |

> Với Redshift Serverless, bạn cũng có thể để `AUTO` cho tất cả và so sánh hiệu năng – đây là một bài thực hành hay.

### 13.4. Load thủ công lần đầu (để hiểu từng bước)

```sql
-- Dimensions: full refresh trong 1 transaction
BEGIN;
DELETE FROM dw.dim_customer;
COPY dw.dim_customer
FROM 's3://olist-de-123456789012-tvd/gold/olist/dim_customer/'
IAM_ROLE default FORMAT AS PARQUET;
END;

-- Fact: 1 tháng
BEGIN;
DELETE FROM stg.fact_orders;
COPY stg.fact_orders
FROM 's3://olist-de-123456789012-tvd/gold/olist/fact_orders/order_ym=2019-11/'
IAM_ROLE default FORMAT AS PARQUET;
DELETE FROM dw.fact_orders WHERE purchase_date_key BETWEEN 20191101 AND 20191131;
INSERT INTO dw.fact_orders SELECT * FROM stg.fact_orders;
END;

-- Kiểm tra lỗi load nếu có
SELECT * FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 20;
```

> Dùng `DELETE` thay vì `TRUNCATE` cho staging/dim vì `TRUNCATE` trong Redshift **tự commit** transaction hiện tại → mất tính nguyên tử.

### 13.5. Tự động hóa: Glue Python shell job `olist_load_redshift`

**Cấp quyền trong Redshift** cho IAM role của Glue (Redshift Data API dùng temporary credentials → database user có tên `IAMR:<role_name>`):

```sql
CREATE USER "IAMR:OlistGlueRole" PASSWORD DISABLE;
GRANT USAGE ON SCHEMA dw, stg TO "IAMR:OlistGlueRole";
GRANT SELECT, INSERT, DELETE ON ALL TABLES IN SCHEMA dw  TO "IAMR:OlistGlueRole";
GRANT SELECT, INSERT, DELETE ON ALL TABLES IN SCHEMA stg TO "IAMR:OlistGlueRole";
```

> Nếu báo user đã tồn tại (Redshift tự tạo ở lần gọi đầu), bỏ qua lệnh `CREATE USER`, chỉ chạy các lệnh `GRANT`. Kiểm tra bằng `SELECT usename FROM pg_user;`.

**Tạo job:** Glue → ETL jobs → Script editor → **Python shell** → Python 3.9 → DPU: 1/16 → IAM role `OlistGlueRole`. Job parameters:

| Key | Value |
| :---- | :---- |
| `--bucket` | `olist-de-123456789012-tvd` |
| `--ingest_date` | `2018-11-01` |
| `--workgroup` | `olist-rs-wg` |
| `--database` | `dev` |
| `--additional-python-modules` | `boto3>=1.28.0` (đảm bảo có tham số `WorkgroupName` của Data API) |

&nbsp;

```py
# olist_load_redshift.py  (Glue Python shell)
import sys
import json
import time
import calendar
import boto3
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["bucket", "ingest_date", "workgroup", "database"])


def resolve_ingest_date(value):
    if value != "from_workflow":
        return value
    w = getResolvedOptions(sys.argv, ["WORKFLOW_NAME", "WORKFLOW_RUN_ID"])
    props = boto3.client("glue").get_workflow_run_properties(
        Name=w["WORKFLOW_NAME"], RunId=w["WORKFLOW_RUN_ID"])["RunProperties"]
    return props["ingest_date"]


BUCKET = args["bucket"]
D = resolve_ingest_date(args["ingest_date"])
GOLD = f"s3://{BUCKET}/gold/olist"
s3 = boto3.client("s3")
rsd = boto3.client("redshift-data")

manifest = json.loads(s3.get_object(
    Bucket=BUCKET, Key=f"gold/_manifests/ingest_date={D}.json")["Body"].read())
months = manifest["months"]
print(f"ingest_date={D} -> months to reload: {months}")


def run_tx(sqls, label):
    """batch_execute_statement chạy các câu SQL trong 1 transaction."""
    resp = rsd.batch_execute_statement(WorkgroupName=args["workgroup"],
                                       Database=args["database"], Sqls=sqls)
    while True:
        d = rsd.describe_statement(Id=resp["Id"])
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(3)
    if d["Status"] != "FINISHED":
        raise Exception(f"[{label}] {d['Status']}: {d.get('Error')}")
    print(f"[{label}] OK")


DIMS = ["dim_date", "dim_product", "dim_seller", "dim_customer"]
FACTS = ["fact_orders", "fact_order_items", "fact_payments", "fact_reviews"]

# 1. Dimensions: full refresh
for t in DIMS:
    run_tx([f"DELETE FROM dw.{t};",
            f"COPY dw.{t} FROM '{GOLD}/{t}/' IAM_ROLE default FORMAT AS PARQUET;"], t)

# 2. Facts: reload từng tháng bị ảnh hưởng
for m in months:
    y, mo = int(m[:4]), int(m[5:7])
    k_from = y * 10000 + mo * 100 + 1
    k_to = y * 10000 + mo * 100 + calendar.monthrange(y, mo)[1]
    for t in FACTS:
        run_tx([
            f"DELETE FROM stg.{t};",
            f"COPY stg.{t} FROM '{GOLD}/{t}/order_ym={m}/' IAM_ROLE default FORMAT AS PARQUET;",
            f"DELETE FROM dw.{t} WHERE purchase_date_key BETWEEN {k_from} AND {k_to};",
            f"INSERT INTO dw.{t} SELECT * FROM stg.{t};",
        ], f"{t} {m}")

print("Load completed")
```

### 13.6. Reconciliation Athena ↔ Redshift

```sql
-- Redshift
SELECT LEFT(purchase_date_key::varchar, 6) AS yyyymm,
       COUNT(*) AS orders, SUM(order_value) AS order_value,
       SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_orders
FROM dw.fact_orders
GROUP BY 1 ORDER BY 1;
```

So sánh với file "số liệu chuẩn" ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 06 - Athena Validation|mục 12.3]] → **mọi tháng phải khớp 100%**.

### 13.7. Tạo view phục vụ BI (cohort retention)

```sql
CREATE OR REPLACE VIEW dw.v_cohort_retention AS
WITH first_buy AS (
  SELECT customer_unique_id, DATE_TRUNC('month', MIN(purchase_ts)) AS cohort_month
  FROM dw.fact_orders
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY 1),
act AS (
  SELECT DISTINCT f.customer_unique_id, fb.cohort_month,
         DATEDIFF(month, fb.cohort_month, DATE_TRUNC('month', f.purchase_ts)) AS month_n
  FROM dw.fact_orders f
  JOIN first_buy fb ON f.customer_unique_id = fb.customer_unique_id
  WHERE f.order_status NOT IN ('canceled', 'unavailable'))
SELECT cohort_month, month_n, COUNT(*) AS customers
FROM act
GROUP BY 1, 2;
```

**Vì sao làm cohort bằng view SQL thay vì DAX?** Cohort cần "lần mua đầu tiên của mỗi khách" trên toàn lịch sử – tính 1 lần trong warehouse rẻ và dễ kiểm thử hơn nhiều so với DAX phức tạp tính lại mỗi lần người dùng click.

### 13.8. User chỉ đọc cho Power BI

```sql
CREATE USER bi_reader PASSWORD 'Change_Me_123!';
GRANT USAGE ON SCHEMA dw TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT SELECT ON TABLES TO bi_reader;
```

**Vì sao:** dashboard **không bao giờ** dùng tài khoản admin; user chỉ có quyền đọc schema `dw` (least privilege).

---
