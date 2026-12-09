---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 10
phase: 4
---

# 10. Phase 4 – Data Modeling & Glue ETL: Silver → Gold

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 05 - DQ at Rest|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 10.

> **Mục tiêu:** thiết kế Star Schema xuất phát **từ câu hỏi nghiệp vụ** ([[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|mục 3]]), sau đó viết job `<account_id>_olist_silver_to_gold`.

### 10.1. Bắt đầu từ câu hỏi, không bắt đầu từ bảng

| Câu hỏi | Cần đo (measure) | Theo chiều (dimension) | ⇒ Thiết kế |
| :---- | :---- | :---- | :---- |
| GMV theo tháng/category/bang | price, freight | date, product, customer, seller | `fact_order_items` (grain: item) |
| On-time rate, delivery days, review theo bang | delay, lead time, score | date, customer | `fact_orders` (grain: đơn) |
| Payment mix, trả góp | payment\_value, installments | date, payment\_type | `fact_payments` (grain: lần thanh toán) |
| Phân tích nội dung review, thời gian phản hồi | score, response hours | date | `fact_reviews` (grain: review) |
| Retention, cohort | customer\_unique\_id, ngày mua | date, customer | dùng `fact_orders` \+ `dim_customer` |

> **Grain** (độ hạt) \= "1 dòng trong fact đại diện cho cái gì". Xác định grain **trước** khi chọn cột. Trộn grain (ví dụ để payment\_value của đơn vào bảng item) sẽ gây **double counting** khi SUM.

### 10.2. Star Schema

```mermaid
erDiagram
    dim_date ||--o{ fact_orders : purchase_date_key
    dim_date ||--o{ fact_order_items : purchase_date_key
    dim_date ||--o{ fact_payments : purchase_date_key
    dim_date ||--o{ fact_reviews : purchase_date_key
    dim_customer ||--o{ fact_orders : customer_sk
    dim_customer ||--o{ fact_order_items : customer_sk
    dim_product ||--o{ fact_order_items : product_id
    dim_seller ||--o{ fact_order_items : seller_id

    fact_orders {
        string order_id PK
        string customer_sk FK
        int purchase_date_key FK
        string order_status
        double delivery_days
        int delay_days
        boolean is_late
        decimal order_value
        int review_score
    }
    fact_order_items {
        string order_id PK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        string customer_sk FK
        decimal price
        decimal freight_value
        boolean is_late
    }
    dim_customer {
        string customer_sk PK
        string customer_unique_id
        string state
        string region
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
```

&nbsp;

### 10.3. Các kỹ thuật modeling được dùng & lý do

| Kỹ thuật | Áp dụng | Vì sao |
| :---- | :---- | :---- |
| **SCD Type 2** | `dim_customer` theo `customer_unique_id` | Khách chuyển nhà: đơn cũ phải được tính cho **địa chỉ cũ** (bang cũ), đơn mới cho địa chỉ mới. Nếu ghi đè (SCD1) thì doanh thu lịch sử theo bang bị "dịch chuyển" sai. |
| **Surrogate key** `customer_sk` | `md5(customer_unique_id ‖ valid_from)` | Mỗi phiên bản địa chỉ có 1 khóa riêng; deterministic → chạy lại ra cùng khóa (idempotent). |
| **Accumulating snapshot** | `fact_orders` chứa đủ các mốc thời gian \+ lead time | Phân tích quy trình (purchase → approve → carrier → deliver) trên 1 dòng. |
| **Denormalize có chủ đích** | `is_late`, `review_score` copy xuống `fact_order_items` | Trả lời "category/seller nào hay giao trễ?" mà không cần join fact-với-fact (anti-pattern trong Power BI). |
| **Role-playing / derived dim** | `dim_date` sinh bằng code | Có đủ ngày kể cả ngày không có đơn; có cờ Black Friday, cuối tuần. |
| **Region** | Map 27 bang → 5 vùng (N, NE, CO, SE, S) | Lãnh đạo xem theo vùng; logistics ở Bắc/Đông Bắc khác hẳn Đông Nam. |

### 10.4. Chiến lược incremental cho Gold – "recompute affected partitions"

```mermaid
flowchart LR
    A[Silver orders<br/>ingest_date = D] --> B[Tháng bị ảnh hưởng<br/>affected order_ym]
    B --> C[Đọc TOÀN BỘ silver<br/>của các tháng đó<br/>từ mọi ingest_date]
    C --> D[Dedup: lấy bản<br/>ingest_date mới nhất]
    D --> E[Tính lại fact<br/>cho các tháng đó]
    E --> F[Purge + ghi đè<br/>partition order_ym]
    G[Dims] --> H[Full rebuild<br/>mỗi lần chạy]
```

&nbsp;

**Vì sao làm vậy?**

- Nếu nguồn gửi lại 1 đơn đã có (đổi trạng thái `shipped → delivered`) ở batch sau, bước dedup "bản mới nhất" sẽ lấy trạng thái mới → **xử lý được CDC đơn giản**.  
- Mỗi lần chỉ tính lại **các tháng bị ảnh hưởng** → chi phí tỉ lệ với batch, không phải với toàn bộ lịch sử.  
- Ghi đè cả partition tháng → chạy lại bao nhiêu lần cũng ra cùng kết quả (**idempotent**).  
- Dim nhỏ (sản phẩm, seller) hoặc cần nhìn toàn bộ lịch sử (SCD2 customer) → **full rebuild** đơn giản và luôn đúng.  
- Job ghi 1 file **manifest** liệt kê các tháng bị ảnh hưởng → job load Redshift biết cần load lại tháng nào (hợp đồng giữa 2 job).

### 10.5. Tạo job `<account_id>_olist_silver_to_gold`

Giống [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Phase 3]] (Spark, Glue 4.0+, G.1X, 2–5 workers, bookmark Disable). Job parameters:

| Key | Value |
| :---- | :---- |
| `--bucket` | `olist-de-123456789012-tvd` |
| `--ingest_date` | `2018-11-01` |

Trước khi chạy lần đầu, Glue database `olist_gold` phải tồn tại (đã tạo ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|Phase 0]]).

### 10.6. Code `<account_id>_olist_silver_to_gold.py`

```py
import sys
import json
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket", "ingest_date"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
# Giữ partition value dạng string (tránh Spark tự đổi "2018-11-01" thành kiểu date)
spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
job = Job(glue)
job.init(args["JOB_NAME"], args)


def resolve_ingest_date(value):
    if value != "from_workflow":
        return value
    w = getResolvedOptions(sys.argv, ["WORKFLOW_NAME", "WORKFLOW_RUN_ID"])
    props = boto3.client("glue").get_workflow_run_properties(
        Name=w["WORKFLOW_NAME"], RunId=w["WORKFLOW_RUN_ID"])["RunProperties"]
    return props["ingest_date"]


BUCKET = args["bucket"]
D = resolve_ingest_date(args["ingest_date"])
SILVER = f"s3://{BUCKET}/silver/olist"
GOLD = f"s3://{BUCKET}/gold/olist"
GOLD_DB = "olist_gold"

REGION = {
    "AC": "N", "AM": "N", "AP": "N", "PA": "N", "RO": "N", "RR": "N", "TO": "N",
    "AL": "NE", "BA": "NE", "CE": "NE", "MA": "NE", "PB": "NE", "PE": "NE", "PI": "NE",
    "RN": "NE", "SE": "NE",
    "DF": "CO", "GO": "CO", "MS": "CO", "MT": "CO",
    "ES": "SE", "MG": "SE", "RJ": "SE", "SP": "SE",
    "PR": "S", "RS": "S", "SC": "S",
}
region_map = F.create_map(*[F.lit(x) for kv in REGION.items() for x in kv])


def silver(table):
    return spark.read.parquet(f"{SILVER}/{table}/")


def latest(df, keys):
    """Giữ bản ghi của ingest_date mới nhất cho mỗi business key."""
    w = Window.partitionBy(*keys).orderBy(F.col("ingest_date").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def seconds_between(end_col, start_col):
    return F.col(end_col).cast("long") - F.col(start_col).cast("long")


def write_gold(df, table, partition_key=None, partitions=None):
    target = f"{GOLD}/{table}"
    if partition_key:
        for p in partitions:
            glue.purge_s3_path(f"{target}/{partition_key}={p}/", {"retentionPeriod": 0})
    else:
        glue.purge_s3_path(f"{target}/", {"retentionPeriod": 0})
    sink = glue.getSink(connection_type="s3", path=target, enableUpdateCatalog=True,
                        updateBehavior="UPDATE_IN_DATABASE",
                        partitionKeys=[partition_key] if partition_key else [])
    sink.setFormat("glueparquet", compression="snappy")
    sink.setCatalogInfo(catalogDatabase=GOLD_DB, catalogTableName=table)
    sink.writeFrame(DynamicFrame.fromDF(df, glue, f"gold_{table}"))


# ===========================================================================
# 1. Xác định các tháng bị ảnh hưởng bởi batch D
# ===========================================================================
orders_s = silver("orders").withColumn(
    "order_ym", F.date_format("order_purchase_timestamp", "yyyy-MM"))
months = sorted(r[0] for r in orders_s.filter(F.col("ingest_date") == D)
                .select("order_ym").distinct().collect())
print(f"ingest_date={D} affects months: {months}")

# ===========================================================================
# 2. DIMENSIONS (full rebuild)
# ===========================================================================
geo = latest(silver("geolocation"), ["zip_code_prefix"]).select("zip_code_prefix", "lat", "lng")

# ---- dim_date
dim_date = (spark.sql("SELECT explode(sequence(to_date('2016-01-01'), to_date('2026-12-31'), "
                      "interval 1 day)) AS date")
            .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
            .withColumn("year", F.year("date"))
            .withColumn("quarter", F.quarter("date"))
            .withColumn("month", F.month("date"))
            .withColumn("month_name", F.date_format("date", "MMM"))
            .withColumn("year_month", F.date_format("date", "yyyy-MM"))
            .withColumn("day", F.dayofmonth("date"))
            .withColumn("day_of_week", ((F.dayofweek("date") + 5) % 7) + 1)  # 1=Mon..7=Sun
            .withColumn("day_name", F.date_format("date", "EEE"))
            .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
            .withColumn("is_black_friday", (F.month("date") == 11) & (F.dayofweek("date") == 6)
                        & F.dayofmonth("date").between(22, 28))
            .select("date_key", "date", "year", "quarter", "month", "month_name", "year_month",
                    "day", "day_of_week", "day_name", "is_weekend", "is_black_friday"))

# ---- dim_product (category tiếng Anh, thiếu bản dịch thì dùng tiếng Bồ)
trans = latest(silver("product_category_name_translation"), ["product_category_name"]) \
    .select("product_category_name", "product_category_name_english")
dim_product = (latest(silver("products"), ["product_id"])
               .join(trans, "product_category_name", "left")
               .select(
                   "product_id",
                   F.coalesce("product_category_name", F.lit("unknown")).alias("category_pt"),
                   F.coalesce("product_category_name_english", "product_category_name",
                              F.lit("unknown")).alias("category_en"),
                   F.col("product_name_length").cast("int").alias("name_length"),
                   F.col("product_description_length").cast("int").alias("description_length"),
                   F.col("product_photos_qty").cast("int").alias("photos_qty"),
                   F.col("product_weight_g").cast("double").alias("weight_g"),
                   F.col("product_length_cm").cast("double").alias("length_cm"),
                   F.col("product_height_cm").cast("double").alias("height_cm"),
                   F.col("product_width_cm").cast("double").alias("width_cm"),
                   (F.col("product_length_cm") * F.col("product_height_cm")
                    * F.col("product_width_cm")).cast("double").alias("volume_cm3")))

# ---- dim_seller
dim_seller = (latest(silver("sellers"), ["seller_id"])
              .join(geo, F.col("seller_zip_code_prefix") == geo.zip_code_prefix, "left")
              .select("seller_id",
                      F.col("seller_zip_code_prefix").alias("zip_code_prefix"),
                      F.col("seller_city").alias("city"),
                      F.col("seller_state").alias("state"),
                      F.coalesce(region_map[F.col("seller_state")], F.lit("UNK")).alias("region"),
                      "lat", "lng"))

# ---- dim_customer (SCD Type 2)
orders_latest_all = latest(orders_s, ["order_id"])
cust_all = latest(silver("customers"), ["customer_id"])
hist = (cust_all.join(orders_latest_all.select("customer_id", "order_purchase_timestamp"),
                      "customer_id")
        .select("customer_unique_id",
                F.col("customer_zip_code_prefix").alias("zip_code_prefix"),
                F.col("customer_city").alias("city"),
                F.col("customer_state").alias("state"),
                F.col("order_purchase_timestamp").alias("ts")))
w_ts = Window.partitionBy("customer_unique_id").orderBy("ts")
versions = (hist.withColumn("addr", F.concat_ws("|", "zip_code_prefix", "city", "state"))
            .withColumn("prev_addr", F.lag("addr").over(w_ts))
            .filter(F.col("prev_addr").isNull() | (F.col("prev_addr") != F.col("addr")))
            .withColumn("valid_from", F.col("ts"))
            .withColumn("next_from", F.lead("ts").over(w_ts)))
dim_customer = (versions
                .withColumn("is_current", F.col("next_from").isNull())
                .withColumn("valid_to", F.coalesce("next_from",
                                                   F.to_timestamp(F.lit("9999-12-31 00:00:00"))))
                .withColumn("customer_sk", F.md5(F.concat_ws("|", "customer_unique_id",
                                                              F.col("valid_from").cast("string"))))
                .join(geo, "zip_code_prefix", "left")
                .select("customer_sk", "customer_unique_id", "zip_code_prefix", "city", "state",
                        F.coalesce(region_map[F.col("state")], F.lit("UNK")).alias("region"),
                        "lat", "lng", "valid_from", "valid_to", "is_current"))
dim_customer = dim_customer.cache()

# ===========================================================================
# 3. FACTS cho các tháng bị ảnh hưởng
# ===========================================================================
orders = latest(orders_s.filter(F.col("order_ym").isin(months)), ["order_id"]).cache()
order_keys = orders.select("order_id")

items = latest(silver("order_items"), ["order_id", "order_item_id"]) \
    .join(order_keys, "order_id", "left_semi")
payments = latest(silver("order_payments"), ["order_id", "payment_sequential"]) \
    .join(order_keys, "order_id", "left_semi")
reviews = latest(silver("order_reviews"), ["review_id", "order_id"]) \
    .join(order_keys, "order_id", "left_semi")

# Referential integrity: item không tìm thấy đơn (đơn bị quarantine) -> log
orphan_items = latest(silver("order_items").filter(F.col("ingest_date") == D),
                      ["order_id", "order_item_id"]) \
    .join(orders_latest_all.select("order_id"), "order_id", "left_anti").count()
print(f"[RI] orphan order_items in batch {D}: {orphan_items}")

# ---- Gắn customer_sk theo phiên bản địa chỉ tại thời điểm mua (range join SCD2)
o_cust = (orders.join(cust_all.select("customer_id", "customer_unique_id"), "customer_id", "left")
          .alias("o")
          .join(dim_customer.select("customer_sk", "customer_unique_id", "valid_from",
                                    "valid_to").alias("d"),
                (F.col("o.customer_unique_id") == F.col("d.customer_unique_id"))
                & (F.col("o.order_purchase_timestamp") >= F.col("d.valid_from"))
                & (F.col("o.order_purchase_timestamp") < F.col("d.valid_to")), "left")
          .select("o.*", "d.customer_sk"))

# ---- Aggregates hỗ trợ
item_agg = items.groupBy("order_id").agg(
    F.count("*").cast("int").alias("items_qty"),
    F.countDistinct("seller_id").cast("int").alias("sellers_qty"),
    F.sum("price").alias("items_value"),
    F.sum("freight_value").alias("freight_sum"))

w_pay = Window.partitionBy("order_id").orderBy(F.col("payment_value").desc(),
                                               F.col("payment_sequential"))
pay_main = payments.withColumn("_rn", F.row_number().over(w_pay)).filter("_rn = 1") \
    .select("order_id", F.col("payment_type").alias("payment_type_main"))
pay_agg = payments.groupBy("order_id").agg(
    F.max("payment_installments").cast("int").alias("installments_max"),
    F.sum("payment_value").alias("payment_value"))

w_rev = Window.partitionBy("order_id").orderBy(F.col("review_creation_date").desc(),
                                               F.col("review_answer_timestamp").desc())
rev_latest = reviews.withColumn("_rn", F.row_number().over(w_rev)).filter("_rn = 1") \
    .select("order_id", "review_score",
            F.col("review_comment_message").isNotNull().alias("has_review_comment"))

# ---- fact_orders (grain: 1 đơn)
fo = (o_cust.join(item_agg, "order_id", "left")
      .join(pay_main, "order_id", "left")
      .join(pay_agg, "order_id", "left")
      .join(rev_latest, "order_id", "left"))
is_delivered = (F.col("order_status") == "delivered") & \
    F.col("order_delivered_customer_date").isNotNull()
delay = F.datediff(F.to_date("order_delivered_customer_date"),
                   F.to_date("order_estimated_delivery_date"))
fact_orders = fo.select(
    "order_id", "customer_sk", "customer_unique_id", "order_status",
    F.col("order_purchase_timestamp").alias("purchase_ts"),
    F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
    F.col("order_approved_at").alias("approved_ts"),
    F.col("order_delivered_carrier_date").alias("carrier_ts"),
    F.col("order_delivered_customer_date").alias("delivered_ts"),
    F.to_date("order_estimated_delivery_date").alias("estimated_date"),
    F.round(seconds_between("order_approved_at", "order_purchase_timestamp") / 3600, 2)
     .alias("approval_hours"),
    F.round(seconds_between("order_delivered_carrier_date", "order_approved_at") / 86400, 2)
     .alias("handling_days"),
    F.round(seconds_between("order_delivered_customer_date", "order_delivered_carrier_date")
            / 86400, 2).alias("transit_days"),
    F.round(seconds_between("order_delivered_customer_date", "order_purchase_timestamp")
            / 86400, 2).alias("delivery_days"),
    F.when(is_delivered, delay).cast("int").alias("delay_days"),
    is_delivered.alias("is_delivered"),
    F.when(is_delivered, delay > 0).alias("is_late"),
    F.coalesce("items_qty", F.lit(0)).cast("int").alias("items_qty"),
    F.coalesce("sellers_qty", F.lit(0)).cast("int").alias("sellers_qty"),
    F.coalesce("items_value", F.lit(0)).cast("decimal(12,2)").alias("items_value"),
    F.coalesce("freight_sum", F.lit(0)).cast("decimal(12,2)").alias("freight_value"),
    (F.coalesce("items_value", F.lit(0)) + F.coalesce("freight_sum", F.lit(0)))
     .cast("decimal(12,2)").alias("order_value"),
    "payment_type_main", "installments_max",
    F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
    F.col("review_score").cast("int").alias("review_score"),
    "has_review_comment",
    "order_ym").cache()

# ---- fact_order_items (grain: 1 item)
fact_order_items = (items.join(
        fact_orders.select("order_id", "customer_sk", "purchase_date_key", "order_status",
                           "is_late", "review_score", "order_ym"), "order_id")
    .select("order_id", F.col("order_item_id").cast("int").alias("order_item_id"),
            "product_id", "seller_id", "customer_sk", "purchase_date_key", "order_status",
            "is_late", "review_score",
            F.col("shipping_limit_date").alias("shipping_limit_ts"),
            F.col("price").cast("decimal(12,2)").alias("price"),
            F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
            (F.col("price") + F.col("freight_value")).cast("decimal(12,2)").alias("item_total"),
            "order_ym"))

# ---- fact_payments (grain: 1 lần thanh toán)
fact_payments = (payments.join(fact_orders.select("order_id", "purchase_date_key", "order_ym"),
                               "order_id")
    .select("order_id", F.col("payment_sequential").cast("int").alias("payment_sequential"),
            "payment_type", F.col("payment_installments").cast("int").alias("payment_installments"),
            F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
            "purchase_date_key", "order_ym"))

# ---- fact_reviews (grain: 1 review)
fact_reviews = (reviews.join(fact_orders.select("order_id", "purchase_date_key", "order_ym"),
                             "order_id")
    .select("review_id", "order_id", "purchase_date_key",
            F.col("review_score").cast("int").alias("review_score"),
            F.col("review_comment_message").isNotNull().alias("has_comment"),
            "review_comment_title", "review_comment_message",
            "review_creation_date", "review_answer_timestamp",
            F.round(seconds_between("review_answer_timestamp", "review_creation_date") / 3600, 2)
             .alias("response_hours"),
            "order_ym"))

# ===========================================================================
# 4. Ghi Gold + manifest
# ===========================================================================
for name, df in [("dim_date", dim_date), ("dim_product", dim_product),
                 ("dim_seller", dim_seller), ("dim_customer", dim_customer)]:
    write_gold(df, name)

if months:
    for name, df in [("fact_orders", fact_orders), ("fact_order_items", fact_order_items),
                     ("fact_payments", fact_payments), ("fact_reviews", fact_reviews)]:
        write_gold(df, name, partition_key="order_ym", partitions=months)

boto3.client("s3").put_object(
    Bucket=BUCKET, Key=f"gold/_manifests/ingest_date={D}.json",
    Body=json.dumps({"ingest_date": D, "months": months, "orphan_items": orphan_items}))

job.commit()
```

### 10.7. Giải thích các đoạn code quan trọng

1. **`latest(df, keys)`**: window `row_number()` theo business key, sắp xếp `ingest_date` giảm dần → giữ bản mới nhất. Đây là cách "upsert" khi lưu trữ bằng Parquet thuần (không có MERGE).  
2. **SCD2 bằng `lag/lead`**: sắp xếp các đơn của 1 khách theo thời gian; dòng nào có địa chỉ khác dòng trước → bắt đầu phiên bản mới. `valid_to` \= `valid_from` của phiên bản sau (hoặc `9999-12-31`).  
3. **Range join** `purchase_ts ∈ [valid_from, valid_to)` → gắn đúng phiên bản địa chỉ tại thời điểm mua.  
4. **`left_semi` join**: lọc items/payments/reviews chỉ của các đơn trong tháng bị ảnh hưởng, không kéo thêm cột.  
5. **`left_anti` join (orphan check)**: đếm item không có đơn tương ứng (thường do đơn bị quarantine) → một dạng kiểm tra **referential integrity**.  
6. **Tiền tệ dùng `decimal(12,2)`**, không dùng `double` → tránh sai số làm tròn khi cộng hàng triệu dòng.  
7. **Thứ tự cột trong `select` là hợp đồng với Redshift**: COPY Parquet map theo thứ tự cột, nên DDL Redshift ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Phase 7]] phải khớp **đúng thứ tự** (cột partition `order_ym` không nằm trong file Parquet).

### 10.8. Chạy & kiểm tra

Chạy lần lượt `--ingest_date=2018-11-01`, `2018-12-01`, ... (theo đúng thứ tự Silver đã có).

```sql
-- Số partition và số đơn theo tháng
SELECT order_ym, count(*) AS orders FROM olist_gold.fact_orders GROUP BY 1 ORDER BY 1;

-- SCD2: khách có nhiều phiên bản địa chỉ
SELECT customer_unique_id, count(*) AS versions
FROM olist_gold.dim_customer GROUP BY 1 HAVING count(*) > 1 ORDER BY 2 DESC LIMIT 10;

-- Mỗi khách chỉ có đúng 1 phiên bản is_current
SELECT count(*) FROM (
  SELECT customer_unique_id FROM olist_gold.dim_customer
  WHERE is_current GROUP BY 1 HAVING count(*) <> 1);       -- phải = 0

-- Không có fact_orders thiếu customer_sk
SELECT count(*) FROM olist_gold.fact_orders WHERE customer_sk IS NULL;   -- kỳ vọng 0 hoặc rất nhỏ

-- Idempotency test: ghi nhận số dòng, chạy lại job cùng ingest_date, so sánh -> phải bằng nhau
SELECT count(*), sum(order_value) FROM olist_gold.fact_orders;
```

---
