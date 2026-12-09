---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 15
phase: 9
---

# 15. Phase 9 – Orchestration với Glue Workflow

[[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 08 - Power BI Dashboard|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 10 - Operations và Cost|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 15.

> **Mục tiêu:** chạy toàn bộ pipeline cho 1 batch bằng **1 lệnh**, đúng thứ tự, dừng khi có lỗi.

### 15.1. Thiết kế DAG

```mermaid
flowchart LR
    S((Start<br/>run property:<br/>ingest_date)) --> J1[<account_id>_olist_raw_to_silver]
    J1 -- SUCCEEDED --> J2[<account_id>_olist_silver_to_gold]
    J2 -- SUCCEEDED --> J3[olist_load_redshift]
    J1 -- FAILED --> X((Stop + alert))
    J2 -- FAILED --> X
    J3 -- FAILED --> X
```

&nbsp;

### 15.2. Cấu hình

1. Ở **cả 3 job**, đổi job parameter `--ingest_date` thành `from_workflow` (code đã có hàm `resolve_ingest_date` đọc giá trị từ *workflow run properties*). Ở job `<account_id>_olist_raw_to_silver`, đặt `--tables` \= `orders,customers,order_items,order_payments,order_reviews,products,sellers`.  
2. Glue → **Workflows (orchestration)** → *Add workflow* → `olist_pipeline` → *Default run properties*: key `ingest_date`, value để trống.  
3. Add trigger **Start**: type *On demand* → thêm job `<account_id>_olist_raw_to_silver`.  
4. Add trigger **after\_silver**: type *Event* → *Start after ALL watched event* → watch `<account_id>_olist_raw_to_silver` \= **SUCCEEDED** → thêm job `<account_id>_olist_silver_to_gold`.  
5. Add trigger **after\_gold**: watch `<account_id>_olist_silver_to_gold` \= SUCCEEDED → thêm job `olist_load_redshift`.

> Muốn chạy thủ công 1 job riêng lẻ (khi debug), override `--ingest_date` bằng giá trị ngày cụ thể ở màn hình *Run with parameters*.

### 15.3. Chạy 1 batch

```sh
aws glue start-workflow-run --name olist_pipeline \
  --run-properties ingest_date=2019-01-01
```

### 15.4. Backfill nhiều batch theo thứ tự

```py
# backfill.py – chạy lần lượt từng ingest_date, dừng nếu có lỗi
import sys
import time
import boto3

BUCKET = "olist-de-123456789012-tvd"
WF = "olist_pipeline"
glue, s3 = boto3.client("glue"), boto3.client("s3")

resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="raw/olist/orders/", Delimiter="/")
dates = sorted(p["Prefix"].split("ingest_date=")[1].strip("/")
               for p in resp.get("CommonPrefixes", []))
dates = [d for d in dates if d > "2018-11-01"]   # initial load đã chạy riêng

for d in dates:
    run_id = glue.start_workflow_run(Name=WF, RunProperties={"ingest_date": d})["RunId"]
    while True:
        run = glue.get_workflow_run(Name=WF, RunId=run_id)["Run"]
        if run["Status"] in ("COMPLETED", "STOPPED", "ERROR"):
            break
        time.sleep(30)
    stats = run.get("Statistics", {})
    print(d, run["Status"], stats)
    if run["Status"] != "COMPLETED" or stats.get("FailedActions", 0) or stats.get("TimeoutActions", 0):
        sys.exit(f"Pipeline failed at ingest_date={d}. Fix and re-run from this date.")
```

> Lưu ý: workflow có trạng thái `COMPLETED` **kể cả khi 1 job bên trong fail** → phải kiểm tra `FailedActions`.

**Vì sao chạy backfill tuần tự?** Batch sau có thể ghi đè/dedup dữ liệu của batch trước (bản ghi mới nhất thắng) → thứ tự quan trọng. Đây cũng là lý do đặt *Maximum concurrency \= 1* cho các job.

### 15.5. Cảnh báo khi job lỗi

Amazon SNS → tạo topic `olist-alerts` → subscribe email. Amazon EventBridge → Rule → Event pattern:

```json
{
  "source": ["aws.glue"],
  "detail-type": ["Glue Job State Change"],
  "detail": {
    "jobName": ["<account_id>_olist_raw_to_silver", "<account_id>_olist_silver_to_gold", "olist_load_redshift"],
    "state": ["FAILED", "TIMEOUT"]
  }
}
```

Target: SNS topic `olist-alerts`.

---
