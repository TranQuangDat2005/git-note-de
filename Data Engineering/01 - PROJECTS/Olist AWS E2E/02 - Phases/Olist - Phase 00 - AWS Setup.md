---
tags: [de, olist, project-phase]
project: Olist AWS E2E
source_section: 6
phase: 0
---

# 6. Phase 0 – Chuẩn bị môi trường AWS

[[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Kiến trúc AWS|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 01 - S3 Raw Ingestion|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 6.

> **Mục tiêu:** có bucket, IAM role, Athena workgroup, Glue databases. **Làm đúng phase này giúp tránh 80% lỗi permission về sau.**

### 6.1. Budget alert (làm đầu tiên\!)

Billing and Cost Management → **Budgets** → Create budget → *Monthly cost budget* → nhập ngưỡng (ví dụ 20 USD) → email nhận cảnh báo. **Vì sao:** Glue và Redshift Serverless tính tiền theo thời gian chạy; quên tắt là mất tiền.

### 6.2. Tạo S3 bucket

Console → S3 → **Create bucket**:

- Name: `<account_id>-olist-de` · Region: `us-east-1`  
- **Block all public access**: ON · Bucket Versioning: OFF (tiết kiệm) · Default encryption: SSE-S3

Tạo các "folder" (prefix) – thực ra S3 không có folder, prefix sẽ tự xuất hiện khi upload, nhưng tạo trước giúp dễ nhìn:

```
raw/olist/
silver/olist/
quarantine/olist/
gold/olist/
scripts/
athena-results/
tmp/
```

Hoặc bằng AWS CLI:

```sh
export BUCKET=olist-de-123456789012-tvd
export REGION=ap-southeast-1
aws s3 mb s3://$BUCKET --region $REGION
for p in raw/olist silver/olist quarantine/olist gold/olist scripts athena-results tmp; do
  aws s3api put-object --bucket $BUCKET --key "$p/"
done
```

### 6.3. IAM role cho Glue: `OlistGlueRole`

IAM → Roles → **Create role** → Trusted entity: *AWS service* → Use case: **Glue** →

1. Attach managed policy: `AWSGlueServiceRole`.  
2. Thêm **inline policy** `OlistBucketAccess` (chỉ cho phép đúng bucket của project – least privilege):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BucketRW",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::olist-de-123456789012-tvd",
                   "arn:aws:s3:::olist-de-123456789012-tvd/*"]
    },
    {
      "Sid": "RedshiftDataApi",
      "Effect": "Allow",
      "Action": ["redshift-data:ExecuteStatement", "redshift-data:BatchExecuteStatement",
                 "redshift-data:DescribeStatement", "redshift-data:GetStatementResult",
                 "redshift-serverless:GetCredentials"],
      "Resource": "*"
    },
    {
      "Sid": "WorkflowProps",
      "Effect": "Allow",
      "Action": ["glue:GetWorkflowRunProperties"],
      "Resource": "*"
    }
  ]
}
```

**Vì sao:** Glue job chạy "dưới danh nghĩa" role này. `AWSGlueServiceRole` cho quyền Glue/CloudWatch/Data Catalog; inline policy cho quyền đọc/ghi đúng bucket của project và gọi Redshift Data API ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 07 - Redshift Warehouse|Phase 7]]\.

### 6.4. Athena workgroup

Athena → **Workgroups** → Create: `<account_id>-olist-wg` → Query result location: `s3://<bucket>/athena-results/` → bật *Override client-side settings* và đặt **Data limits per query** (ví dụ 10 GB) để tránh query vô tình scan quá nhiều.

### 6.5. Glue databases

Athena (workgroup `olist-wg`) chạy:

```sql
CREATE DATABASE IF NOT EXISTS <account_id>_olist_raw;
CREATE DATABASE IF NOT EXISTS <account_id>_olist_silver;
CREATE DATABASE IF NOT EXISTS <account_id>_olist_gold;
```

Kiểm tra trong Glue → Data Catalog → Databases: thấy 3 database.

---
