---
tags: [de, index]
---
# Bản đồ kiến thức Data Engineering

[[00 - HOME/Home Page|Trang chủ]]

22 ghi chú gốc được nhóm theo chủ đề; tên file và nội dung được giữ nguyên để bảo toàn liên kết.

## SQL & Databases

- [[Declarative]]
- [[Procedural]]
- [[Execution Plan]]
- [[Physical Join Algorithms]]
- [[3 Types of index]]
- [[2 Types of partitioning]]
- [[Materialized view]]
- [[Locking]]

## Data Modeling

- [[Fact Table]]
- [[Dimension Table]]
- [[Fact Measure]]
- [[Surrogate Key (SK)]]
- [[Slowly Changing Dimensions]]

## Databricks & Ingestion

- [[Lakeflow]]
- [[Lakeflow Connect]]
- [[Ingestion Type (databrick)]]
- [[Spark Ingestion Code]]
- [[COPY INTO]]
- [[_metadata]]
- [[_rescued_data]]
- [[Volume]]

## Storage

- [[ADLS]]

## Gợi ý thứ tự học

1. SQL & Databases: đọc kế hoạch thực thi và các cách tối ưu truy vấn.
2. Data Modeling: xác định grain, fact, dimension, measure và SCD.
3. Storage, Databricks & Ingestion: theo dõi luồng dữ liệu từ file nguồn đến table.
4. Chọn một bài thực hành trong [[01 - PROJECTS/DE Projects|Dự án DE]].

Nguồn và phiên bản: [[99 - META/Repo Import|Repo Import]].

## AWS Data Engineering

- [[02 - AREAS/Data Engineering/05 - AWS Data Engineering/AWS Data Engineering - Olist|Bản đồ kiến thức AWS qua Olist]].
- [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Olist AWS E2E]] — dự án thực hành S3, Glue, DQ, Athena, Redshift và Power BI.

![[mermaid-diagram.png]]