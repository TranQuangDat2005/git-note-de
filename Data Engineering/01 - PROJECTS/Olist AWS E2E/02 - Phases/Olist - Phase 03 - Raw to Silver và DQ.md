---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 9
phase: 3
---

# 9. Phase 3 – Glue ETL: Raw → Silver + Glue Data Quality

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 02 - Catalog và Profiling|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 9.

> **Mục tiêu:** viết job `<account_id>_olist_raw_to_silver` xử lý **1 batch** (`ingest_date`): đọc CSV → ép kiểu → chuẩn hóa → dedup → **Evaluate Data Quality** → tách dòng đạt/không đạt → ghi Silver (Parquet) \+ Quarantine → cập nhật Catalog.

### 9.1. Luồng xử lý trong job

```mermaid
flowchart LR
    R[Raw CSV<br/>ingest_date=D] --> T[Cast types<br/>+ Standardize]
    T --> DD[Dedup<br/>theo business key]
    DD --> DQ{EvaluateDataQuality<br/>row-level}
    DQ -- Passed --> S[(Silver Parquet<br/>ingest_date=D)]
    DQ -- Failed --> Q[(Quarantine<br/>+ rule fail)]
    DQ --> CB{reject ratio > 2%?}
    CB -- Yes --> X[FAIL job<br/>circuit breaker]
```

&nbsp;

### 9.2. Các quyết định thiết kế

| Quyết định | Lý do |
| :---- | :---- |
| Job nhận tham số `--ingest_date` thay vì dùng Job Bookmark | Biết chính xác batch nào được xử lý, chạy lại (rerun/backfill) bất kỳ batch nào. Bookmark tiện nhưng khó kiểm soát khi cần chạy lại batch cũ. |
| Đọc CSV với `inferSchema=false` rồi tự cast | Infer schema chậm (đọc 2 lần) và có thể đoán sai (zip → int mất số 0). Tự định nghĩa kiểu \= **schema là hợp đồng**. |
| Chuẩn hóa **trước** khi chạy DQ | Lỗi "fixable" (viết hoa, khoảng trắng) không nên bị quarantine oan. |
| Dedup **trước** DQ | Tránh đếm 1 lỗi 2 lần và để rule `IsUnique` có ý nghĩa. |
| `purge_s3_path` partition đích rồi mới ghi | Ghi lại cùng 1 batch không bị nhân đôi → **idempotent**. |
| Ghi qua `getSink(enableUpdateCatalog=True)` | Tự tạo bảng & thêm partition vào Catalog, không cần chạy crawler cho Silver/Gold. |
| Circuit breaker 2% | Lỗi lẻ tẻ thì cách ly và chạy tiếp; lỗi hàng loạt (nguồn đổi format, file hỏng) thì **dừng** để không làm bẩn downstream. |

### 9.3. Data Quality rulesets (DQDL)

DQDL (Data Quality Definition Language) là ngôn ngữ khai báo rule của Glue Data Quality. Rule **row-level** (như `IsComplete`, `ColumnValues`) cho biết **từng dòng** đạt hay không → dùng để quarantine. Rule **dataset-level** (như `RowCount`, `IsUnique`) đánh giá cả tập.

| Bảng | Rule | Bắt lỗi gì |
| :---- | :---- | :---- |
| orders | `IsComplete "order_id"`, `IsComplete "customer_id"`, `IsComplete "order_purchase_timestamp"` | Thiếu khóa / thiếu ngày mua |
| orders | `ColumnValues "order_status" in [...]` | Trạng thái lạ |
| orders | `ColumnValues "dq_ts_valid" = 1` | Ngày giao \< ngày mua (cột cờ tính trong code) |
| order\_items | `IsComplete "seller_id"`, `ColumnValues "price" > 0`, `ColumnValues "freight_value" >= 0` | Thiếu seller, giá âm |
| order\_payments | `ColumnValues "payment_value" >= 0`, `ColumnValues "payment_type" in [...]` | Giá trị âm, loại thanh toán lạ |
| order\_reviews | `ColumnValues "review_score" in [1,2,3,4,5]` | Điểm ngoài khoảng |
| customers/sellers | `ColumnValues "..._state" in [27 bang]`, `ColumnLength "..._zip_code_prefix" = 5` | Bang không hợp lệ, zip sai |

### 9.4. Tạo job trên Glue Console

Glue → ETL jobs → **Script editor** → Engine: Spark → *Start fresh* → dán code ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|mục 9.5]]. Tab **Job details**:

| Thiết lập | Giá trị | Ghi chú |
| :---- | :---- | :---- |
| Name | `<account_id>_olist_raw_to_silver` |  |
| IAM Role | `OlistGlueRole` |  |
| Glue version | Glue 4.0 (hoặc mới hơn) | Có sẵn thư viện `awsgluedq` |
| Language | Python 3 |  |
| Worker type / Number of workers | G.1X / 2 (initial load: 5\) | Bắt đầu nhỏ, tăng khi cần |
| Job bookmark | **Disable** | Dùng tham số `ingest_date` |
| Job timeout | 60 phút | Tránh job treo tốn tiền |
| Maximum concurrency | 1 | Không chạy 2 batch song song ghi cùng bảng |
| Script path | `s3://<bucket>/scripts/` |  |
| Temporary path | `s3://<bucket>/tmp/` |  |

**Job parameters:**

| Key | Value (mặc định) |
| :---- | :---- |
| `--bucket` | `olist-de-123456789012-tvd` |
| `--ingest_date` | `2018-11-01` |
| `--tables` | `orders,customers,order_items,order_payments,order_reviews,products,sellers,geolocation,product_category_name_translation` |
| `--max_reject_ratio` | `0.02` |

> Với batch synthetic, `--tables` bỏ `geolocation,product_category_name_translation` (2 bảng này chỉ có ở initial load).

### 9.5. Code `<account_id>_olist_raw_to_silver.py`

```py
import sys
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from awsglue.transforms import SelectFromCollection
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# 0. Tham số & context
# ---------------------------------------------------------------------------
args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket", "ingest_date", "tables",
                                     "max_reject_ratio"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)


def resolve_ingest_date(value):
    """Cho phép lấy ingest_date từ Glue Workflow run properties (Phase 9)."""
    if value != "from_workflow":
        return value
    w = getResolvedOptions(sys.argv, ["WORKFLOW_NAME", "WORKFLOW_RUN_ID"])
    props = boto3.client("glue").get_workflow_run_properties(
        Name=w["WORKFLOW_NAME"], RunId=w["WORKFLOW_RUN_ID"])["RunProperties"]
    return props["ingest_date"]


BUCKET = args["bucket"]
D = resolve_ingest_date(args["ingest_date"])
TABLES = [t.strip() for t in args["tables"].split(",") if t.strip()]
MAX_REJECT = float(args["max_reject_ratio"])
RAW = f"s3://{BUCKET}/raw/olist"
SILVER = f"s3://{BUCKET}/silver/olist"
QUAR = f"s3://{BUCKET}/quarantine/olist"
SILVER_DB = "olist_silver"
print(f"Processing ingest_date={D}, tables={TABLES}")

UF = ["AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
      "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"]
UF_DQDL = "[" + ",".join(f'"{u}"' for u in UF) + "]"
STATUS = ["delivered", "shipped", "canceled", "unavailable", "invoiced",
          "processing", "created", "approved"]
STATUS_DQDL = "[" + ",".join(f'"{s}"' for s in STATUS) + "]"


# ---------------------------------------------------------------------------
# 1. Helpers
# ---------------------------------------------------------------------------
def ts(c):
    return F.to_timestamp(F.col(c), "yyyy-MM-dd HH:mm:ss")


def zip5(c):
    return F.lpad(F.trim(F.col(c).cast("string")), 5, "0")


def txt_lower(c):
    return F.lower(F.trim(F.col(c)))


def read_raw(table):
    path = f"{RAW}/{table}/ingest_date={D}/"
    return (spark.read
            .option("header", "true")
            .option("multiLine", "true")   # comment review có xuống dòng
            .option("quote", '"')
            .option("escape", '"')
            .option("inferSchema", "false")
            .csv(path))


# ---------------------------------------------------------------------------
# 2. Transform từng bảng: cast + standardize + dedup
# ---------------------------------------------------------------------------
def t_orders(df):
    for c in ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
              "order_delivered_customer_date", "order_estimated_delivery_date"]:
        df = df.withColumn(c, ts(c))
    df = df.withColumn("order_status", txt_lower("order_status"))
    # Cờ kiểm tra logic thời gian: ngày giao không được trước ngày mua
    df = df.withColumn("dq_ts_valid", F.when(
        F.col("order_delivered_customer_date").isNotNull()
        & (F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")), 0
    ).otherwise(1))
    return df.dropDuplicates(["order_id"])


def t_customers(df):
    return (df.withColumn("customer_zip_code_prefix", zip5("customer_zip_code_prefix"))
              .withColumn("customer_city", txt_lower("customer_city"))
              .withColumn("customer_state", F.upper(F.trim("customer_state")))
              .dropDuplicates(["customer_id"]))


def t_order_items(df):
    return (df.withColumn("order_item_id", F.col("order_item_id").cast("int"))
              .withColumn("shipping_limit_date", ts("shipping_limit_date"))
              .withColumn("price", F.col("price").cast("decimal(12,2)"))
              .withColumn("freight_value", F.col("freight_value").cast("decimal(12,2)"))
              .dropDuplicates(["order_id", "order_item_id"]))


def t_order_payments(df):
    return (df.withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
              .withColumn("payment_type", txt_lower("payment_type"))
              .withColumn("payment_installments", F.col("payment_installments").cast("int"))
              .withColumn("payment_value", F.col("payment_value").cast("decimal(12,2)"))
              .dropDuplicates(["order_id", "payment_sequential"]))


def t_order_reviews(df):
    return (df.withColumn("review_score", F.col("review_score").cast("int"))
              .withColumn("review_creation_date", ts("review_creation_date"))
              .withColumn("review_answer_timestamp", ts("review_answer_timestamp"))
              .dropDuplicates(["review_id", "order_id"]))


def t_products(df):
    df = (df.withColumnRenamed("product_name_lenght", "product_name_length")
            .withColumnRenamed("product_description_lenght", "product_description_length")
            .withColumn("product_category_name", txt_lower("product_category_name")))
    for c in ["product_name_length", "product_description_length", "product_photos_qty"]:
        df = df.withColumn(c, F.col(c).cast("double").cast("int"))
    for c in ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
        df = df.withColumn(c, F.col(c).cast("double"))
    return df.dropDuplicates(["product_id"])


def t_sellers(df):
    return (df.withColumn("seller_zip_code_prefix", zip5("seller_zip_code_prefix"))
              .withColumn("seller_city", txt_lower("seller_city"))
              .withColumn("seller_state", F.upper(F.trim("seller_state")))
              .dropDuplicates(["seller_id"]))


def t_geolocation(df):
    # Lọc toạ độ ngoài Brazil, gom về 1 dòng / zip prefix để tránh fan-out khi join
    df = (df.withColumn("zip_code_prefix", zip5("geolocation_zip_code_prefix"))
            .withColumn("lat", F.col("geolocation_lat").cast("double"))
            .withColumn("lng", F.col("geolocation_lng").cast("double"))
            .filter(F.col("lat").between(-34, 5.5) & F.col("lng").between(-74, -34)))
    return (df.groupBy("zip_code_prefix")
              .agg(F.expr("percentile_approx(lat, 0.5)").alias("lat"),
                   F.expr("percentile_approx(lng, 0.5)").alias("lng"),
                   F.first(txt_lower("geolocation_city")).alias("city"),
                   F.first(F.upper(F.trim("geolocation_state"))).alias("state")))


def t_translation(df):
    return (df.withColumn("product_category_name", txt_lower("product_category_name"))
              .withColumn("product_category_name_english",
                          txt_lower("product_category_name_english"))
              .dropDuplicates(["product_category_name"]))


# ---------------------------------------------------------------------------
# 3. Ruleset DQDL cho từng bảng
# ---------------------------------------------------------------------------
RULES = {
    "orders": f"""Rules = [
        IsComplete "order_id",
        IsComplete "customer_id",
        IsComplete "order_purchase_timestamp",
        ColumnValues "order_status" in {STATUS_DQDL},
        ColumnValues "dq_ts_valid" = 1
    ]""",
    "customers": f"""Rules = [
        IsComplete "customer_id",
        IsComplete "customer_unique_id",
        ColumnLength "customer_zip_code_prefix" = 5,
        ColumnValues "customer_state" in {UF_DQDL}
    ]""",
    "order_items": """Rules = [
        IsComplete "order_id",
        IsComplete "product_id",
        IsComplete "seller_id",
        ColumnValues "order_item_id" >= 1,
        ColumnValues "price" > 0,
        ColumnValues "freight_value" >= 0
    ]""",
    "order_payments": """Rules = [
        IsComplete "order_id",
        ColumnValues "payment_type" in ["credit_card","boleto","voucher","debit_card","not_defined"],
        ColumnValues "payment_installments" >= 0,
        ColumnValues "payment_value" >= 0
    ]""",
    "order_reviews": """Rules = [
        IsComplete "review_id",
        IsComplete "order_id",
        ColumnValues "review_score" in [1,2,3,4,5]
    ]""",
    "products": """Rules = [
        IsComplete "product_id"
    ]""",
    "sellers": f"""Rules = [
        IsComplete "seller_id",
        ColumnLength "seller_zip_code_prefix" = 5,
        ColumnValues "seller_state" in {UF_DQDL}
    ]""",
    "geolocation": """Rules = [
        IsComplete "zip_code_prefix",
        IsComplete "lat",
        IsComplete "lng"
    ]""",
    "product_category_name_translation": """Rules = [
        IsComplete "product_category_name"
    ]""",
}

TRANSFORMS = {
    "orders": t_orders, "customers": t_customers, "order_items": t_order_items,
    "order_payments": t_order_payments, "order_reviews": t_order_reviews,
    "products": t_products, "sellers": t_sellers, "geolocation": t_geolocation,
    "product_category_name_translation": t_translation,
}
DQ_COLS = ["DataQualityRulesPass", "DataQualityRulesFail", "DataQualityRulesSkip",
           "DataQualityEvaluationResult"]


# ---------------------------------------------------------------------------
# 4. Evaluate Data Quality (row-level) -> tách good / bad
# ---------------------------------------------------------------------------
def evaluate_dq(df, table):
    dyf = DynamicFrame.fromDF(df, glue, f"dq_{table}")
    results = EvaluateDataQuality().process_rows(
        frame=dyf,
        ruleset=RULES[table],
        publishing_options={
            "dataQualityEvaluationContext": f"silver_{table}",
            "enableDataQualityCloudWatchMetrics": True,
            "enableDataQualityResultsPublishing": True,
        },
        additional_options={"performanceTuning.caching": "CACHE_NOTHING"},
    )
    rule_outcomes = SelectFromCollection.apply(dfc=results, key="ruleOutcomes").toDF()
    rule_outcomes.show(truncate=False)          # in ra log CloudWatch
    rows = SelectFromCollection.apply(dfc=results, key="rowLevelOutcomes").toDF().cache()
    good = rows.filter(F.col("DataQualityEvaluationResult") == "Passed").drop(*DQ_COLS)
    bad = rows.filter(F.col("DataQualityEvaluationResult") != "Passed")
    return good, bad, rows


# ---------------------------------------------------------------------------
# 5. Writers (idempotent)
# ---------------------------------------------------------------------------
def write_silver(df, table):
    target = f"{SILVER}/{table}"
    glue.purge_s3_path(f"{target}/ingest_date={D}/", {"retentionPeriod": 0})
    sink = glue.getSink(connection_type="s3", path=target, enableUpdateCatalog=True,
                        updateBehavior="UPDATE_IN_DATABASE", partitionKeys=["ingest_date"])
    sink.setFormat("glueparquet", compression="snappy")
    sink.setCatalogInfo(catalogDatabase=SILVER_DB, catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glue, f"out_{table}"))


def write_quarantine(df, table):
    df.write.mode("overwrite").parquet(f"{QUAR}/{table}/ingest_date={D}/")


# ---------------------------------------------------------------------------
# 6. Main loop
# ---------------------------------------------------------------------------
summary = []
for table in TABLES:
    try:
        raw = read_raw(table)
    except Exception as e:  # batch này không có bảng đó
        print(f"[SKIP] {table}: {e}")
        continue

    raw_cnt = raw.count()
    clean = TRANSFORMS[table](raw).withColumn("ingest_date", F.lit(D))
    dedup_cnt = clean.count()

    good, bad, rows = evaluate_dq(clean, table)
    good_cnt, bad_cnt = good.count(), bad.count()
    ratio = bad_cnt / dedup_cnt if dedup_cnt else 0.0
    summary.append((table, raw_cnt, raw_cnt - dedup_cnt, good_cnt, bad_cnt, round(ratio, 4)))
    print(f"[{table}] raw={raw_cnt} duplicates={raw_cnt - dedup_cnt} "
          f"good={good_cnt} quarantined={bad_cnt} reject_ratio={ratio:.4f}")

    # Circuit breaker: lỗi hàng loạt -> dừng, không publish
    if ratio > MAX_REJECT:
        write_quarantine(bad, table)
        raise Exception(f"[{table}] reject ratio {ratio:.2%} > {MAX_REJECT:.2%}. "
                        f"Stop pipeline. Check {QUAR}/{table}/ingest_date={D}/")

    if table == "orders":
        good = good.drop("dq_ts_valid")
    write_silver(good, table)
    if bad_cnt > 0:
        write_quarantine(bad, table)
    rows.unpersist()

# Bảng tổng hợp phục vụ reconciliation
spark.createDataFrame(summary, ["table", "raw_rows", "duplicates_removed", "silver_rows",
                                "quarantined_rows", "reject_ratio"]) \
     .withColumn("ingest_date", F.lit(D)) \
     .coalesce(1).write.mode("overwrite") \
     .parquet(f"s3://{BUCKET}/silver/_dq_summary/ingest_date={D}/")

job.commit()
```

### 9.6. Giải thích các đoạn code quan trọng

1. **`EvaluateDataQuality().process_rows(...)`** trả về một *collection* gồm:  
   - `ruleOutcomes`: mỗi rule 1 dòng (Passed/Failed \+ lý do) → dùng để báo cáo.  
   - `rowLevelOutcomes`: dữ liệu gốc **thêm 4 cột** `DataQualityRulesPass`, `DataQualityRulesFail`, `DataQualityRulesSkip`, `DataQualityEvaluationResult` → dùng để tách good/bad.  
2. **`enableDataQualityResultsPublishing`**: kết quả hiện trong tab *Data quality* của job trên console; **`enableDataQualityCloudWatchMetrics`**: đẩy metric lên CloudWatch để đặt alarm.  
3. **`purge_s3_path(..., {"retentionPeriod": 0})`**: xóa toàn bộ file trong partition đích trước khi ghi → chạy lại batch không bị trùng.  
4. **Cột `dq_ts_valid`**: DQDL kiểm tra từng cột; với rule liên quan **nhiều cột** (ngày giao so với ngày mua), ta tính cờ trong Spark rồi để DQDL kiểm tra cờ → vẫn có kết quả row-level để quarantine.  
5. **Bảng `_dq_summary`**: số liệu để chứng minh *raw \= duplicates \+ silver \+ quarantine* (NFR-04).

### 9.7. Chạy & kiểm tra

1. Chạy job với `--ingest_date=2018-11-01` (initial load, 9 bảng) → sau đó chạy `2018-12-01` (batch đầu tiên, 7 bảng).  
2. Xem tab **Runs** → log (CloudWatch) có dòng `[orders] raw=... duplicates=... good=... quarantined=...`.  
3. Tab **Data quality** của job: xem rule nào fail.  
4. Athena:

```sql
-- Tạo bảng đọc file summary (chạy 1 lần)
CREATE EXTERNAL TABLE IF NOT EXISTS olist_silver.dq_summary (
  `table` string, raw_rows bigint, duplicates_removed bigint, silver_rows bigint,
  quarantined_rows bigint, reject_ratio double)
PARTITIONED BY (ingest_date string)
STORED AS PARQUET
LOCATION 's3://olist-de-123456789012-tvd/silver/_dq_summary/';

MSCK REPAIR TABLE olist_silver.dq_summary;   -- chạy lại sau mỗi batch mới

-- Reconciliation: raw = duplicates + silver + quarantine  -> diff phải = 0
SELECT ingest_date, "table", raw_rows, duplicates_removed, silver_rows, quarantined_rows,
       raw_rows - duplicates_removed - silver_rows - quarantined_rows AS diff
FROM olist_silver.dq_summary
ORDER BY ingest_date, "table";
```

5. So sánh số dòng quarantined với **log của generator** (số lỗi đã bơm). Chênh lệch nhỏ là bình thường (ví dụ 1 dòng bị bơm 2 lỗi, hoặc dòng trùng có lỗi đã bị dedup trước).

6. Đọc quarantine để xem lý do: tạo database `olist_quarantine` (`CREATE DATABASE olist_quarantine;`) và 1 crawler trỏ vào `s3://<bucket>/quarantine/olist/` (target database `olist_quarantine`). Sau đó:

```sql
-- Cột dataqualityrulesfail chứa danh sách rule bị vi phạm của từng dòng
SELECT order_id, order_item_id, price, seller_id, dataqualityrulesfail
FROM olist_quarantine.order_items
LIMIT 20;

SELECT rule, count(*) AS n_rows
FROM olist_quarantine.order_items
CROSS JOIN UNNEST(dataqualityrulesfail) AS t(rule)
GROUP BY rule ORDER BY n_rows DESC;
```

> **Lưu ý về Glue Data Catalog của Silver:** bảng silver được tạo tự động lần đầu ghi. Nếu đổi schema (thêm/bớt cột) trong lúc phát triển, hãy **xóa bảng trong Catalog và xóa prefix S3** rồi chạy lại, tránh schema cũ/mới lẫn lộn.

> **Bài tập thử circuit breaker:** chạy lại 1 batch với `--max_reject_ratio 0.0001` → job phải **FAILED**, Silver của bảng vi phạm **không bị ghi đè** và các job phía sau (Gold, Redshift) **không chạy**. Giải thích vì sao đây là hành vi mong muốn.

---
