---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 5
---

# 5. Kiến trúc & công nghệ sử dụng

[[03 - RESOURCES/Olist AWS E2E/Olist - Synthetic Data Generator|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 00 - AWS Setup|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 5.

### 5.1. Kiến trúc chi tiết

```mermaid
flowchart TB
    subgraph SRC[Nguồn]
        K[Kaggle Olist CSV]
        GEN[olist_enrich.py]
    end
    subgraph S3[Amazon S3 - Data Lake]
        RAW[(raw/olist/table/ingest_date=)]
        SIL[(silver/olist/table/ingest_date=)]
        QUA[(quarantine/olist/table/ingest_date=)]
        GOLD[(gold/olist/fact_x/order_ym=<br/>gold/olist/dim_x/)]
    end
    subgraph GLUE[AWS Glue]
        CR[Crawler raw]
        J1[Job 1: raw_to_silver<br/>PySpark + EvaluateDataQuality]
        J2[Job 2: silver_to_gold<br/>PySpark]
        J3[Job 3: load_redshift<br/>Python shell + Redshift Data API]
        DQ[Data Quality rulesets<br/>on Data Catalog]
        CAT[(Data Catalog<br/>olist_raw / olist_silver / olist_gold)]
        WF[Glue Workflow]
    end
    ATH[Amazon Athena]
    RS[(Redshift Serverless<br/>stg + dw)]
    PBI[Power BI Desktop]

    K --> RAW
    GEN --> RAW
    RAW --> CR --> CAT
    RAW --> J1 --> SIL
    J1 --> QUA
    SIL --> J2 --> GOLD
    J1 & J2 --> CAT
    CAT --> DQ
    CAT --> ATH
    GOLD --> J3 --> RS --> PBI
    WF -.-> J1 & J2 & J3
```

&nbsp;

### 5.2. Vai trò từng dịch vụ – vì sao chọn?

| Dịch vụ | Vai trò trong project | Vì sao dùng nó (thay vì cách khác) |
| :---- | :---- | :---- |
| **Amazon S3** | Data Lake: lưu Raw, Silver, Gold, Quarantine | Rẻ, bền (11 số 9), không giới hạn dung lượng, tách storage khỏi compute → nhiều engine (Glue, Athena, Redshift) cùng đọc 1 bản dữ liệu |
| **AWS Glue Data Catalog** | Metastore: lưu schema, partition của các bảng trên S3 | "Mục lục" chung cho Athena, Glue, Redshift Spectrum – định nghĩa 1 lần, dùng mọi nơi |
| **AWS Glue ETL** | Chạy PySpark serverless để clean, transform, model | Không phải quản lý cluster, trả tiền theo DPU-giây, xử lý được dữ liệu lớn |
| **AWS Glue Data Quality** | Kiểm tra chất lượng bằng DQDL (trong job & trên catalog) | Rule khai báo (declarative), có row-level outcome để quarantine, kết quả publish lên CloudWatch & console |
| **Amazon Athena** | SQL trực tiếp trên S3: khám phá raw, kiểm thử silver/gold, ad-hoc | Serverless, trả theo TB scan – rất hợp để validate & ad-hoc; không cần load |
| **Amazon Redshift Serverless** | Data Warehouse phục vụ BI | Hiệu năng ổn định cho dashboard nhiều người dùng, MPP, dist/sort key, không quản lý node |
| **Power BI Desktop** | Xây dashboard | Công cụ BI phổ biến, có connector Amazon Redshift native |

> **Câu hỏi thường gặp: Đã có Athena sao còn cần Redshift?** Athena tối ưu cho truy vấn ad-hoc, không thường xuyên, tính tiền theo lượng dữ liệu scan. Dashboard thì được refresh và truy vấn liên tục bởi nhiều người, cần độ trễ thấp và ổn định → warehouse như Redshift phù hợp hơn. Trong thực tế hai thứ bổ sung nhau: **Lake (S3 \+ Athena) cho khám phá & lưu trữ lâu dài, Warehouse (Redshift) cho phục vụ BI.**

### 5.3. Thiết kế các tầng dữ liệu (Medallion)

| Tầng | Định dạng | Partition | Nội dung | Nguyên tắc |
| :---- | :---- | :---- | :---- | :---- |
| **Raw (Bronze)** | CSV gốc | `ingest_date` | Bản sao y nguyên của nguồn | Immutable, không sửa, không xóa → luôn có thể reprocess |
| **Quarantine** | Parquet | `ingest_date` | Dòng vi phạm DQ \+ danh sách rule fail | Để điều tra & báo lại cho nguồn |
| **Silver** | Parquet/Snappy | `ingest_date` | Đúng kiểu, chuẩn hóa, dedup trong batch, đã qua DQ | 1 bảng silver ↔ 1 bảng nguồn |
| **Gold** | Parquet/Snappy | Fact: `order_ym`; Dim: không partition | Star schema phục vụ phân tích | Thiết kế theo câu hỏi nghiệp vụ |

**Vì sao Silver partition theo `ingest_date` còn Gold partition theo `order_ym`?**

- Silver phản ánh **cách dữ liệu đến** → xử lý theo batch, ghi đè đúng partition của batch là đủ để idempotent.  
- Gold phản ánh **cách dữ liệu được hỏi** → người dùng lọc theo tháng mua hàng, nên partition theo `order_ym` để Athena chỉ đọc đúng các tháng cần (partition pruning).

### 5.4. Naming convention

| Đối tượng | Quy ước | Ví dụ |
| :---- | :---- | :---- |
| S3 bucket | `<account_id>-olist-de` | `thangvd15-olist-de` |
| Glue database | `olist_<layer>` | `olist_raw`, `olist_silver`, `olist_gold` |
| Glue job | `olist_<from>_to_<to>` | `<account_id>_olist_raw_to_silver` |
| Bảng fact/dim | `fact_<process>`, `dim_<entity>` | `fact_orders`, `dim_customer` |
| Redshift schema | `stg` (staging), `dw` (warehouse) | `dw.fact_orders` |
| Region | `ap-southeast-1` (Singapore) | gần Việt Nam |

---
