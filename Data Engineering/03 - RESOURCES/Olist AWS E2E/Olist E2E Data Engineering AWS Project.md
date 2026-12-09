# Project E2E Data Engineering trên AWS – Olist Brazilian E-Commerce

> Stack: Amazon S3 (Data Lake) · AWS Glue ETL · AWS Glue Data Quality · Amazon Athena · Amazon Redshift Serverless · Power BI Desktop

---

## Mục lục

1. [Giới thiệu chung](#1-giới-thiệu-chung)  
2. [Dataset Olist trên Kaggle](#2-dataset-olist-trên-kaggle)  
3. [Requirement bài toán](#3-requirement-bài-toán)  
4. [Làm giàu dataset (Synthetic Data Generator)](#4-làm-giàu-dataset-synthetic-data-generator)  
5. [Kiến trúc & công nghệ sử dụng](#5-kiến-trúc--công-nghệ-sử-dụng)  
6. [Phase 0 – Chuẩn bị môi trường AWS](#6-phase-0--chuẩn-bị-môi-trường-aws)  
7. [Phase 1 – Ingest dữ liệu vào S3 Raw zone](#7-phase-1--ingest-dữ-liệu-vào-s3-raw-zone)  
8. [Phase 2 – Data Catalog & khám phá Raw bằng Athena](#8-phase-2--data-catalog--khám-phá-raw-bằng-athena)  
9. [Phase 3 – Glue ETL: Raw → Silver \+ Glue Data Quality](#9-phase-3--glue-etl-raw--silver--glue-data-quality)  
10. [Phase 4 – Data Modeling & Glue ETL: Silver → Gold](#10-phase-4--data-modeling--glue-etl-silver--gold)  
11. [Phase 5 – Glue Data Quality trên Data Catalog (DQ at rest)](#11-phase-5--glue-data-quality-trên-data-catalog-dq-at-rest)  
12. [Phase 6 – Phân tích & kiểm thử bằng Athena](#12-phase-6--phân-tích--kiểm-thử-bằng-athena)  
13. [Phase 7 – Load vào Redshift Serverless](#13-phase-7--load-vào-redshift-serverless)  
14. [Phase 8 – Dashboard với Power BI Desktop](#14-phase-8--dashboard-với-power-bi-desktop)  
15. [Phase 9 – Orchestration với Glue Workflow](#15-phase-9--orchestration-với-glue-workflow)  
16. [Phase 10 – Vận hành, chi phí & dọn dẹp](#16-phase-10--vận-hành-chi-phí--dọn-dẹp)  
17. [Deliverables & tiêu chí nghiệm thu](#17-deliverables--tiêu-chí-nghiệm-thu)  
18. [Lỗi thường gặp & cách xử lý](#18-lỗi-thường-gặp--cách-xử-lý)  
19. [Mở rộng (nâng cao)](#19-mở-rộng-nâng-cao)

---

## 1\. Giới thiệu chung

### 1.1. Bối cảnh

**Olist** là một marketplace thương mại điện tử của Brazil: kết nối các shop nhỏ (seller) với các sàn lớn. Khách hàng đặt hàng → seller đóng gói → giao cho đơn vị vận chuyển → khách nhận hàng → khách được mời đánh giá (review).

Trong project này, học viên đóng vai **Data Engineer của Olist**. Ban lãnh đạo muốn có một **nền tảng dữ liệu tập trung** để trả lời các câu hỏi về doanh thu, giao hàng, mức độ hài lòng của khách hàng và hiệu quả của seller. Hiện tại dữ liệu nằm rải rác ở các file export CSV từ hệ thống bán hàng (OLTP), mỗi tháng có thêm một batch mới.

### 1.2. Mục tiêu học tập

Sau project, học viên có thể:

| \# | Năng lực | Thể hiện qua |
| :---- | :---- | :---- |
| 1 | Thiết kế Data Lake nhiều tầng (Raw/Bronze → Silver → Gold) trên S3 | Cấu trúc bucket, partition, naming convention |
| 2 | Viết Glue ETL job (PySpark) idempotent, chạy incremental theo batch | Job `raw_to_silver`, `silver_to_gold` |
| 3 | Áp dụng Data Quality: chuẩn hóa, dedup, quarantine, circuit breaker | Ruleset DQDL, bảng quarantine, DQ report |
| 4 | Mô hình hóa dữ liệu phân tích (Star Schema, SCD Type 2, grain) | Thiết kế fact/dim |
| 5 | Truy vấn data lake bằng Athena, tối ưu chi phí scan | SQL phân tích, partition pruning |
| 6 | Load dữ liệu vào Redshift Serverless theo pattern staging → merge | COPY, DELETE \+ INSERT trong transaction |
| 7 | Xây dashboard Power BI trên mô hình sao | Data model, DAX measures, 5 trang báo cáo |
| 8 | Orchestrate pipeline end-to-end | Glue Workflow \+ run properties |

### 1.3. Bức tranh tổng thể

```mermaid
flowchart LR
    A[Kaggle Olist CSV<br/>+ Synthetic Generator] -->|aws s3 cp| B[(S3 Raw<br/>CSV, ingest_date=)]
    B -->|Glue ETL #1<br/>clean + DQ| C[(S3 Silver<br/>Parquet)]
    B -.->|bad rows| Q[(S3 Quarantine)]
    C -->|Glue ETL #2<br/>model| D[(S3 Gold<br/>Star schema Parquet)]
    C & D --- CAT[Glue Data Catalog]
    CAT --> ATH[Athena<br/>ad-hoc / validate]
    D -->|COPY| RS[(Redshift Serverless<br/>dw schema)]
    RS --> PBI[Power BI Desktop]
    WF[Glue Workflow] -. orchestrate .-> B & C & D & RS
```

&nbsp;

---

## 2\. Dataset Olist trên Kaggle

### 2.1. Link

- **Kaggle:** [https\://www\.kaggle.com/datasets/olistbr/brazilian-ecommerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

Tải bằng Kaggle CLI (cần file `kaggle.json` – tạo ở Kaggle → Settings → API → Create New Token):

```sh
pip install kaggle
mkdir -p ./data/olist
kaggle datasets download -d olistbr/brazilian-ecommerce -p ./data/olist --unzip
ls ./data/olist
```

### 2.2. Các file và ý nghĩa nghiệp vụ

| File | Số dòng (xấp xỉ) | Grain (1 dòng \= ?) | Ghi chú nghiệp vụ |
| :---- | :---- | :---- | :---- |
| `olist_orders_dataset.csv` | \~99K | 1 đơn hàng | Trạng thái \+ 5 mốc thời gian vòng đời đơn |
| `olist_customers_dataset.csv` | \~99K | 1 `customer_id` (= 1 đơn) | `customer_unique_id` mới là "người" thật |
| `olist_order_items_dataset.csv` | \~113K | 1 item trong đơn | Giá, phí ship, seller của từng item |
| `olist_order_payments_dataset.csv` | \~104K | 1 lần thanh toán | 1 đơn có thể trả bằng nhiều phương thức |
| `olist_order_reviews_dataset.csv` | \~99K | 1 review | Điểm 1–5, comment tiếng Bồ Đào Nha |
| `olist_products_dataset.csv` | \~33K | 1 sản phẩm | Category tiếng Bồ, kích thước, cân nặng |
| `olist_sellers_dataset.csv` | \~3K | 1 seller | Zip, city, state |
| `olist_geolocation_dataset.csv` | \~1M | 1 điểm toạ độ | Nhiều toạ độ cho cùng 1 zip prefix |
| `product_category_name_translation.csv` | 71 | 1 category | Dịch category sang tiếng Anh |

Khoảng thời gian dữ liệu gốc: **09/2016 → 10/2018**.

### 2.3. ERD

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : "customer_id"
    ORDERS ||--o{ ORDER_ITEMS : "order_id"
    ORDERS ||--o{ ORDER_PAYMENTS : "order_id"
    ORDERS ||--o{ ORDER_REVIEWS : "order_id"
    PRODUCTS ||--o{ ORDER_ITEMS : "product_id"
    SELLERS ||--o{ ORDER_ITEMS : "seller_id"
    CATEGORY_TRANSLATION ||--o{ PRODUCTS : "product_category_name"
    GEOLOCATION }o--o{ CUSTOMERS : "zip_code_prefix"
    GEOLOCATION }o--o{ SELLERS : "zip_code_prefix"
```

&nbsp;

### 2.4. Vòng đời đơn hàng (rất quan trọng để hiểu dữ liệu)

```mermaid
flowchart LR
    P[purchase<br/>order_purchase_timestamp] --> A[approved<br/>order_approved_at]
    A --> C[giao cho carrier<br/>order_delivered_carrier_date]
    C --> D[khách nhận<br/>order_delivered_customer_date]
    P -. cam kết .-> E[order_estimated_delivery_date]
```

&nbsp;

- **Approval time** \= approved − purchase (boleto thường mất 1–3 ngày, thẻ tín dụng vài phút).  
- **Handling time** \= carrier − approved (seller đóng gói).  
- **Transit time** \= delivered − carrier (vận chuyển, phụ thuộc khoảng cách).  
- **Delay** \= delivered − estimated (\> 0 là **giao trễ** → ảnh hưởng mạnh tới review score).

### 2.5. Những "cái bẫy" của dữ liệu gốc (học viên phải xử lý)

| Bẫy | Hệ quả nếu không xử lý | Cách xử lý trong project |
| :---- | :---- | :---- |
| `customer_id` khác nhau cho mỗi đơn, `customer_unique_id` mới là 1 người | Đếm khách hàng sai, không tính được repeat customer | Dùng `customer_unique_id` cho mọi KPI về khách |
| Cột bị sai chính tả: `product_name_lenght`, `product_description_lenght` | Code khó đọc | Rename trong Silver |
| Zip prefix mất số 0 đầu khi mở bằng Excel/pandas (`01037` → `1037`) | Join với geolocation hụt dữ liệu | `lpad(zip, 5, '0')` |
| Geolocation có nhiều toạ độ/1 zip, có toạ độ nằm ngoài Brazil | Join nhân bản dòng (fan-out) | Lọc bounding box Brazil, aggregate về 1 dòng/zip |
| Review comment chứa dấu phẩy, xuống dòng | Đọc CSV bị lệch cột | `multiLine=true`, `quote/escape = "` |
| Một số category không có bản dịch / category null | Mất dữ liệu khi inner join | Left join \+ `coalesce` |
| 1 đơn có nhiều review, `review_id` trùng | Nhân đôi điểm review | Dedup, lấy review mới nhất cho mỗi đơn |
| Đơn `canceled/unavailable` không có ngày giao | Sai KPI giao hàng | KPI giao hàng chỉ tính trên đơn `delivered` |

---

## 3\. Requirement bài toán

### 3.1. Stakeholders & câu hỏi nghiệp vụ

| Stakeholder | Câu hỏi cần trả lời |
| :---- | :---- |
| **CEO / Ban điều hành** | GMV, số đơn, AOV theo tháng tăng trưởng thế nào (MoM, YoY)? Black Friday đóng góp bao nhiêu? |
| **Category Manager** | Category nào đóng góp nhiều doanh thu nhất? Category nào tăng/giảm? Tính mùa vụ theo category? |
| **Head of Logistics** | Tỉ lệ giao đúng hạn theo bang/khu vực? Thời gian giao trung bình? Tuyến (seller state → customer state) nào hay trễ? Phí ship chiếm bao nhiêu % giá trị đơn? |
| **Customer Experience (CX)** | Review score trung bình? Giao trễ ảnh hưởng review thế nào? Tỉ lệ review 1–2 sao? |
| **Seller Success** | Seller nào doanh thu cao, seller nào hay giao trễ/bị review thấp? Bao nhiêu seller mới mỗi tháng? |
| **Marketing / CRM** | Bao nhiêu khách quay lại mua lần 2? Retention theo cohort tháng mua đầu tiên? Phương thức thanh toán & số kỳ trả góp phổ biến? |

### 3.2. KPI definitions (thống nhất định nghĩa – "single source of truth")

| KPI | Định nghĩa | Ghi chú |
| :---- | :---- | :---- |
| **Orders** | Số `order_id` distinct | Theo ngày mua (`order_purchase_timestamp`) |
| **GMV** | Σ `price` của item | Không gồm freight; loại đơn `canceled`, `unavailable` khi báo cáo doanh thu thực |
| **Freight** | Σ `freight_value` |  |
| **Order Value** | GMV \+ Freight của đơn |  |
| **AOV** | Σ Order Value / Orders |  |
| **Customers** | Số `customer_unique_id` distinct | **Không** dùng `customer_id` |
| **Repeat Customer Rate** | % khách có ≥ 2 đơn trong kỳ |  |
| **On-time Delivery Rate** | Đơn delivered có `delivered_date ≤ estimated_date` / tổng đơn delivered |  |
| **Avg Delivery Days** | AVG(delivered − purchase) theo ngày | Chỉ đơn delivered |
| **Avg Review Score** | AVG(review\_score) | Mỗi đơn lấy review mới nhất |
| **Cancel Rate** | Đơn `canceled` \+ `unavailable` / tổng đơn |  |
| **Freight Ratio** | Freight / Order Value |  |

### 3.3. Functional Requirements

| ID | Requirement |
| :---- | :---- |
| FR-01 | Ingest đầy đủ 9 file gốc (initial load) và các batch hàng tháng vào S3 Raw, **giữ nguyên bản gốc** (immutable). |
| FR-02 | Chuẩn hóa dữ liệu ở Silver: đúng kiểu dữ liệu, chuẩn hóa text, dedup, sửa lỗi có thể sửa. |
| FR-03 | Dòng vi phạm Data Quality không sửa được phải đưa vào **Quarantine** kèm lý do, không được âm thầm xóa. |
| FR-04 | Nếu tỉ lệ dòng lỗi của 1 bảng \> **2%** → job **dừng** (circuit breaker), không publish dữ liệu xấu xuống downstream. |
| FR-05 | Gold layer theo **Star Schema**: 4 fact \+ 4 dim (mục 10). Dim customer theo **SCD Type 2** (khách chuyển địa chỉ). |
| FR-06 | Gold được đăng ký trong Glue Data Catalog và truy vấn được bằng Athena. |
| FR-07 | Gold được load vào Redshift Serverless (schema `dw`), incremental theo tháng bị ảnh hưởng. |
| FR-08 | Dashboard Power BI gồm 5 trang: Executive Overview, Sales & Category, Delivery & Logistics, Customer Experience & Seller, Customer Retention. |
| FR-09 | Toàn bộ pipeline chạy được bằng 1 lệnh cho 1 `ingest_date` (orchestration). |

### 3.4. Non-Functional Requirements

| ID | Requirement | Vì sao |
| :---- | :---- | :---- |
| NFR-01 | **Idempotent**: chạy lại cùng 1 batch ra cùng 1 kết quả, không nhân bản dữ liệu | Retry khi lỗi là chuyện hằng ngày |
| NFR-02 | Lưu Silver/Gold dạng **Parquet \+ Snappy**, partition hợp lý | Giảm chi phí Athena, tăng tốc |
| NFR-03 | **Least privilege** IAM, S3 Block Public Access, mã hoá SSE-S3 | Bảo mật dữ liệu khách hàng |
| NFR-04 | Có **reconciliation**: số dòng raw \= silver \+ quarantine \+ duplicates bị loại | Chứng minh không mất dữ liệu |
| NFR-05 | Chi phí: tắt/xóa tài nguyên sau buổi học, đặt usage limit cho Redshift | Tránh "bill shock" |
| NFR-06 | Code lưu Git, có README, naming convention thống nhất | Làm việc nhóm, review |

### 3.5. Data volume mục tiêu

| Nguồn | Khoảng thời gian | Đơn hàng (xấp xỉ) |
| :---- | :---- | :---- |
| Olist gốc (initial load) | 09/2016 – 10/2018 | \~99K |
| Synthetic (monthly batches) | 11/2018 – 12/2020 | \~1.3–1.6M với tham số mặc định (có thể tăng lên 5M+) |

---

## 4\. Làm giàu dataset (Synthetic Data Generator)

### 4.1. Vì sao không "nhân bản" dữ liệu?

Cách dễ nhất là copy file 10 lần và đổi `order_id`. Nhưng khi đó:

- Cùng 1 khách mua lặp lại y hệt 10 lần cùng 1 giây → **repeat rate, cohort vô nghĩa**.  
- Không có tăng trưởng, không có mùa vụ → **biểu đồ xu hướng phẳng**, không có gì để phân tích.  
- Giá không đổi theo thời gian, phí ship không liên quan khoảng cách → **mất quan hệ nhân quả** mà dashboard cần thể hiện.  
- Không có dữ liệu bẩn → **không có gì để Data Quality bắt**.

Mục tiêu: dữ liệu sinh ra phải **"thật về nghiệp vụ"**: giữ phân phối, giữ quan hệ giữa các bảng, giữ quan hệ nhân quả (khoảng cách → phí ship → thời gian giao → giao trễ → review thấp).

### 4.2. Phương pháp: Profile → Generate → Validate

```mermaid
flowchart LR
    S[Olist gốc] --> P[1. Profiling<br/>học phân phối thực nghiệm]
    P --> G[2. Generate theo tháng<br/>áp business rules]
    G --> I[3. Inject lỗi có kiểm soát]
    I --> O[CSV theo batch<br/>ingest_date=]
    O --> V[4. Validate<br/>so phân phối với gốc]
```

&nbsp;

**Empirical sampling** (lấy mẫu từ phân phối thực nghiệm): thay vì tự bịa "thời gian giao trung bình 10 ngày", ta lấy mẫu ngẫu nhiên **từ chính các giá trị thời gian giao thực tế** của tuyến (bang seller → bang khách). Cách này giữ được cả trung bình lẫn "đuôi dài" (những đơn giao rất trễ) – thứ mà công thức tự chế thường bỏ sót.

### 4.3. Business rules được áp dụng

| \# | Khía cạnh | Rule trong generator | Học từ dữ liệu gốc? |
| :---- | :---- | :---- | :---- |
| 1 | **Volume theo ngày** | `orders_per_day × (1+growth)^năm × hệ số thứ trong tuần × hệ số tháng × hệ số sự kiện`, cộng nhiễu Poisson | Hệ số thứ trong tuần: có |
| 2 | **Sự kiện** | Black Friday ×4, cuối tuần BF \+ Cyber Monday ×1.8, tuần trước Ngày của Mẹ (Brazil) ×1.3, 1–20/12 ×1.2, 24–31/12 ×0.7 | Rule nghiệp vụ |
| 3 | **Giờ đặt hàng** | Theo phân phối giờ thực tế (ít đơn lúc 3–5h sáng) | Có |
| 4 | **Khách hàng** | 10% đơn từ khách cũ (`customer_unique_id` có sẵn), 90% khách mới; vị trí khách theo phân phối zip thực tế (SP, RJ, MG chiếm phần lớn) | Có |
| 5 | **`customer_id` mỗi đơn 1 mã mới** | Giữ đúng "quirk" của Olist | Có |
| 6 | **Khách chuyển nhà** | 5% khách cũ đổi zip/city/state → phục vụ **SCD Type 2** | Rule nghiệp vụ |
| 7 | **Sản phẩm & seller mới** | Mỗi tháng thêm 400 sản phẩm mới (clone thuộc tính từ sản phẩm cùng category \+ nhiễu), 40% đến từ seller mới; seller mới phân bố theo vị trí seller thực tế | Có |
| 8 | **Category theo mùa** | Tỉ trọng category theo từng tháng trong năm | Có |
| 9 | **Số item/đơn** | Theo phân phối thực tế; đơn nhiều item thường là cùng 1 sản phẩm (mua nhiều cái) hoặc cùng 1 seller | Có |
| 10 | **Giá** | Giá trung vị của sản phẩm × lạm phát 5%/năm × nhiễu ±8%; dịp Black Friday 60% item giảm 10–30% | Có \+ rule |
| 11 | **Phí ship** | Hồi quy `freight = a + b·cân_nặng + c·khoảng_cách` fit từ dữ liệu gốc, khoảng cách \= haversine(seller, customer) | Có |
| 12 | **Timeline đơn** | Approval delay theo **phương thức thanh toán**; handling time; transit time theo **tuyến bang→bang**; estimated date theo bang khách | Có |
| 13 | **Trạng thái đơn** | Tỉ lệ canceled/unavailable như gốc; đơn gần ngày snapshot chưa giao xong → `shipped/invoiced/created`, các mốc thời gian tương lai để NULL | Có \+ rule |
| 14 | **Thanh toán** | Tỉ trọng credit\_card/boleto/voucher/debit như gốc; số kỳ trả góp phụ thuộc giá trị đơn; một số đơn kết hợp voucher \+ thẻ; **Σ payment \= Σ(price \+ freight)** | Có |
| 15 | **Review** | Điểm review lấy mẫu theo nhóm **giao đúng hạn / giao trễ / không giao được** → giao trễ ⇒ điểm thấp; review tạo sau ngày giao; comment lấy từ pool comment thật cùng mức điểm | Có |
| 16 | **Dữ liệu bẩn** | Bơm \~0.5% lỗi: trùng dòng, status viết hoa, ngày giao \< ngày mua, giá âm, thiếu seller\_id, review\_score \= 0/6, state viết thường | Rule cho bài DQ |

### 4.4. Cấu trúc output

Generator ghi mỗi tháng thành 1 batch, **mô phỏng việc hệ thống nguồn export dữ liệu tháng trước vào ngày 1 tháng sau**:

```
output/
├── orders/ingest_date=2018-12-01/orders_201811.csv
├── customers/ingest_date=2018-12-01/customers_201811.csv
├── order_items/ingest_date=2018-12-01/order_items_201811.csv
├── order_payments/ingest_date=2018-12-01/order_payments_201811.csv
├── order_reviews/ingest_date=2018-12-01/order_reviews_201811.csv
├── products/ingest_date=2018-12-01/products_201811.csv      # chỉ sản phẩm MỚI của tháng
├── sellers/ingest_date=2018-12-01/sellers_201811.csv        # chỉ seller MỚI của tháng
└── ... (tương tự cho các tháng tiếp theo)
```

Tên cột **giữ nguyên 100%** như file gốc → pipeline chỉ cần viết 1 lần cho cả initial load lẫn incremental.

### 4.5. Chạy generator

Yêu cầu: Python 3.9+, `pandas`, `numpy` (chạy được trên máy cá nhân hoặc trong container PySpark local Docker).

```sh
pip install pandas numpy

python olist_enrich.py \
  --src ./data/olist \
  --out ./output \
  --start 2018-11-01 --end 2020-12-31 \
  --orders-per-day 1500 \
  --growth 0.30 \
  --dirty-rate 0.005 \
  --seed 42
```

&nbsp;

| Tham số | Ý nghĩa | Gợi ý |
| :---- | :---- | :---- |
| `--start/--end` | Khoảng thời gian sinh dữ liệu | Bắt đầu 2018-11-01 để nối tiếp dữ liệu gốc |
| `--orders-per-day` | Số đơn/ngày tại thời điểm `start` | 1500 (\~1.5M đơn) · 5000 (\~5M đơn) |
| `--growth` | Tăng trưởng mỗi năm | 0.3 \= 30%/năm |
| `--dirty-rate` | Tỉ lệ bơm lỗi | 0.005 (0.5%); đặt 0 nếu muốn dữ liệu sạch |
| `--seed` | Seed ngẫu nhiên | Cố định để cả lớp có cùng dữ liệu |

Generator chạy **từng tháng một** nên bộ nhớ chỉ phụ thuộc số đơn/tháng, không phụ thuộc tổng số tháng. Cuối mỗi tháng script in số lượng bản ghi và số lỗi đã bơm (lưu lại log này để đối chiếu với kết quả Data Quality ở Phase 3).

### 4.6. Source code `olist_enrich.py`

<details>
<summary><b>Bấm để xem toàn bộ code</b></summary>

&nbsp;

```py
"""
olist_enrich.py
----------------
Sinh thêm dữ liệu cho bộ Olist Brazilian E-Commerce theo hướng "giống thật về nghiệp vụ",
không chỉ nhân bản số dòng.

Ý tưởng chính: HỌC phân phối từ dữ liệu gốc (profiling) -> SINH dữ liệu mới theo từng tháng
với các ràng buộc nghiệp vụ (thời gian, địa lý, thanh toán, đánh giá...).

Cách chạy (ví dụ):
    python olist_enrich.py --src ./data/olist --out ./output \
        --start 2018-11-01 --end 2020-12-31 \
        --orders-per-day 1500 --growth 0.30 --dirty-rate 0.005 --seed 42

Output (giữ nguyên tên cột như bộ gốc, chia theo batch tháng):
    output/<table>/ingest_date=YYYY-MM-DD/<table>_YYYYMM.csv
"""
import argparse
import os
from collections import defaultdict

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# 0. Cấu hình chung
# ---------------------------------------------------------------------------
FILES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geo": "olist_geolocation_dataset.csv",
}
OUT_NAME = {  # tên thư mục output (trùng tên bảng trong Data Catalog)
    "orders": "orders", "customers": "customers", "items": "order_items",
    "payments": "order_payments", "reviews": "order_reviews",
    "products": "products", "sellers": "sellers",
}
ORDER_TS = ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
            "order_delivered_customer_date", "order_estimated_delivery_date"]
TS_FMT = "%Y-%m-%d %H:%M:%S"

INFLATION_PER_YEAR = 0.05      # lạm phát giá bán (Brazil ~4-6%/năm)
REPEAT_RATE = 0.10             # tỉ lệ đơn đến từ khách cũ (gốc ~3%, tăng lên để có bài toán retention)
MOVE_RATE = 0.05               # khách cũ đổi địa chỉ (phục vụ SCD Type 2)
NEW_PRODUCTS_PER_MONTH = 400   # sản phẩm mới lên sàn mỗi tháng
NEW_SELLER_SHARE = 0.4         # % sản phẩm mới đến từ seller mới
REVIEW_RATE = 0.97             # % đơn có review


def hexid(rng, n):
    """Sinh n id dạng 32 ký tự hex giống Olist (deterministic theo seed)."""
    if n == 0:
        return np.array([], dtype=object)
    h = rng.bytes(16 * n).hex()
    return np.array([h[i * 32:(i + 1) * 32] for i in range(n)], dtype=object)


def haversine_km(lat1, lng1, lat2, lng2):
    lat1, lng1, lat2, lng2 = map(np.radians, (lat1, lng1, lat2, lng2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lng2 - lng1) / 2) ** 2
    return 6371 * 2 * np.arcsin(np.sqrt(a))


def fmt_ts(s):
    return pd.to_datetime(s).dt.strftime(TS_FMT).where(pd.notna(s), None)


# ---------------------------------------------------------------------------
# 1. Load dữ liệu gốc
# ---------------------------------------------------------------------------
def load(src):
    d = {k: pd.read_csv(os.path.join(src, v)) for k, v in FILES.items()}
    for c in ORDER_TS:
        d["orders"][c] = pd.to_datetime(d["orders"][c])
    d["items"]["shipping_limit_date"] = pd.to_datetime(d["items"]["shipping_limit_date"])
    for c in ["review_creation_date", "review_answer_timestamp"]:
        d["reviews"][c] = pd.to_datetime(d["reviews"][c])
    return d


# ---------------------------------------------------------------------------
# 2. Profiling: học phân phối nghiệp vụ từ dữ liệu gốc
# ---------------------------------------------------------------------------
class Profile:
    def __init__(self, d, rng):
        o, c, it, p, r, pr, s, g = (d[k] for k in
                                    ["orders", "customers", "items", "payments", "reviews",
                                     "products", "sellers", "geo"])
        self.rng = rng

        # --- Địa lý: zip prefix -> lat/lng (lọc toạ độ ngoài Brazil)
        g = g[g.geolocation_lat.between(-34, 5.5) & g.geolocation_lng.between(-74, -34)]
        self.geo = g.groupby("geolocation_zip_code_prefix").agg(
            lat=("geolocation_lat", "median"), lng=("geolocation_lng", "median"))
        st = g.groupby("geolocation_state").agg(lat=("geolocation_lat", "median"),
                                                lng=("geolocation_lng", "median"))
        self.state_centroid = st

        # --- Phân bố zip khách hàng (giữ đúng tỉ trọng SP, RJ, MG...)
        cz = c.groupby("customer_zip_code_prefix").agg(
            city=("customer_city", "first"), state=("customer_state", "first"),
            n=("customer_id", "size"))
        self.cust_zip = cz.index.values
        self.cust_zip_city = cz.city.values
        self.cust_zip_state = cz.state.values
        self.cust_zip_p = (cz.n / cz.n.sum()).values

        # --- Phân bố zip seller (seller mới cũng tập trung SP như thực tế)
        sz = s.groupby("seller_zip_code_prefix").agg(
            city=("seller_city", "first"), state=("seller_state", "first"),
            n=("seller_id", "size"))
        self.sell_zip = sz.index.values
        self.sell_zip_city = sz.city.values
        self.sell_zip_state = sz.state.values
        self.sell_zip_p = (sz.n / sz.n.sum()).values

        # --- Giờ đặt hàng & ngày trong tuần
        hp = o.order_purchase_timestamp.dt.hour.value_counts(normalize=True).sort_index()
        self.hour_p = hp.reindex(range(24), fill_value=0).values
        self.hour_p = self.hour_p / self.hour_p.sum()
        dw = o.order_purchase_timestamp.dt.dayofweek.value_counts(normalize=True).sort_index()
        self.dow_factor = (dw / dw.mean()).reindex(range(7), fill_value=1).values

        # --- Sản phẩm, category, listing (product, seller)
        it2 = it.merge(pr[["product_id", "product_category_name"]], on="product_id", how="left")
        it2["product_category_name"] = it2.product_category_name.fillna("sem_categoria")
        it2 = it2.merge(o[["order_id", "order_purchase_timestamp"]], on="order_id")
        it2["month"] = it2.order_purchase_timestamp.dt.month

        base_price = it2.groupby("product_id").price.median()
        listing = it2.groupby(["product_id", "seller_id", "product_category_name"]).size()
        listing = listing.rename("w").reset_index()
        listing["base_price"] = listing.product_id.map(base_price)
        self.listing = listing  # sẽ được bổ sung sản phẩm mới theo tháng

        # Tỉ trọng category theo tháng (seasonality theo ngành hàng)
        cm = pd.crosstab(it2.month, it2.product_category_name)
        cm = (cm + 1).div((cm + 1).sum(axis=1), axis=0)  # smoothing
        self.cat_month = cm

        # Số item / đơn và xác suất "nhiều item cùng 1 sản phẩm"
        k = it.groupby("order_id").size()
        self.k_vals = k.value_counts(normalize=True).sort_index()
        multi = it[it.order_id.isin(k[k > 1].index)]
        same = multi.groupby("order_id").product_id.nunique().eq(1).mean()
        self.p_same_product = float(same) if not np.isnan(same) else 0.6

        # --- Mô hình freight = a + b*weight_kg + c*distance_100km (hồi quy tuyến tính)
        f = it.merge(pr[["product_id", "product_weight_g"]], on="product_id") \
              .merge(s[["seller_id", "seller_zip_code_prefix"]], on="seller_id") \
              .merge(o[["order_id", "customer_id"]], on="order_id") \
              .merge(c[["customer_id", "customer_zip_code_prefix"]], on="customer_id")
        f = f.join(self.geo, on="seller_zip_code_prefix").join(
            self.geo, on="customer_zip_code_prefix", rsuffix="_c").dropna(
            subset=["lat", "lat_c", "product_weight_g"])
        dist = haversine_km(f.lat, f.lng, f.lat_c, f.lng_c) / 100
        X = np.column_stack([np.ones(len(f)), f.product_weight_g / 1000, dist])
        coef, *_ = np.linalg.lstsq(X, f.freight_value.values, rcond=None)
        self.freight_coef = coef
        resid = np.log(np.clip(f.freight_value.values, 1, None)) - np.log(np.clip(X @ coef, 1, None))
        self.freight_sigma = float(np.clip(np.std(resid), 0.1, 0.6))
        self.weight_by_product = pr.set_index("product_id").product_weight_g

        # --- Thời gian: lấy mẫu thực nghiệm (empirical) cho từng giai đoạn
        op = o.merge(p[p.payment_sequential == 1][["order_id", "payment_type"]], on="order_id")
        op["approve_s"] = (op.order_approved_at - op.order_purchase_timestamp).dt.total_seconds()
        self.approve_s = {t: g.approve_s.dropna().clip(lower=60).values
                          for t, g in op.groupby("payment_type") if g.approve_s.notna().sum() > 0}
        self.approve_all = op.approve_s.dropna().clip(lower=60).values

        handling = (o.order_delivered_carrier_date - o.order_approved_at).dt.total_seconds()
        self.handling_s = handling.dropna().clip(lower=3600).values

        oc = o.merge(c[["customer_id", "customer_state"]], on="customer_id")
        oc = oc.merge(it[["order_id", "seller_id"]].drop_duplicates("order_id"), on="order_id") \
               .merge(s[["seller_id", "seller_state"]], on="seller_id")
        oc["transit_s"] = (oc.order_delivered_customer_date - oc.order_delivered_carrier_date) \
            .dt.total_seconds()
        oc = oc[oc.transit_s > 3600]
        self.transit_pair = {k: g.transit_s.values for k, g in
                             oc.groupby(["seller_state", "customer_state"]) if len(g) >= 30}
        self.transit_state = {k: g.transit_s.values for k, g in oc.groupby("customer_state")}
        self.transit_all = oc.transit_s.values

        est = o.merge(c[["customer_id", "customer_state"]], on="customer_id")
        est["est_d"] = (est.order_estimated_delivery_date.dt.normalize()
                        - est.order_purchase_timestamp.dt.normalize()).dt.days
        est = est[est.est_d > 0]
        self.est_state = {k: g.est_d.values for k, g in est.groupby("customer_state")}
        self.est_all = est.est_d.values

        sl = it.merge(o[["order_id", "order_approved_at"]], on="order_id")
        self.ship_limit_s = (sl.shipping_limit_date - sl.order_approved_at).dt.total_seconds() \
            .dropna().clip(lower=3600).values

        # --- Trạng thái đơn
        vc = o.order_status.value_counts(normalize=True)
        self.p_canceled = float(vc.get("canceled", 0.006))
        self.p_unavailable = float(vc.get("unavailable", 0.006))

        # --- Thanh toán
        first = p[p.payment_sequential == 1]
        pt = first[first.payment_type != "not_defined"].payment_type.value_counts(normalize=True)
        self.pay_types, self.pay_p = pt.index.values, pt.values
        multi_pay = p.groupby("order_id").size()
        self.p_voucher_combo = float((multi_pay > 1).mean())
        cc = p[p.payment_type == "credit_card"].copy()
        cc["bucket"] = pd.cut(cc.payment_value, [0, 50, 100, 200, 500, 1000, np.inf], labels=False)
        self.inst_by_bucket = {b: g.payment_installments.clip(lower=1).values
                               for b, g in cc.groupby("bucket")}

        # --- Review: phân phối điểm theo tình trạng giao hàng
        rv = r.drop_duplicates("order_id").merge(o, on="order_id")
        rv["late"] = rv.order_delivered_customer_date.dt.normalize() > rv.order_estimated_delivery_date
        deliv = rv[rv.order_status == "delivered"]
        self.score_p = {
            "ontime": deliv[~deliv.late].review_score.value_counts(normalize=True).sort_index(),
            "late": deliv[deliv.late].review_score.value_counts(normalize=True).sort_index(),
            "not_delivered": rv[rv.order_status != "delivered"].review_score
                .value_counts(normalize=True).sort_index(),
        }
        for k_ in self.score_p:  # fallback nếu thiếu
            if self.score_p[k_].empty:
                self.score_p[k_] = pd.Series([0.1, 0.05, 0.1, 0.2, 0.55], index=[1, 2, 3, 4, 5])
        lag = (deliv.review_creation_date - deliv.order_delivered_customer_date.dt.normalize()).dt.days
        self.review_lag_d = lag[(lag >= 0) & (lag <= 30)].values
        ans = (r.review_answer_timestamp - r.review_creation_date).dt.total_seconds()
        self.answer_s = ans[ans > 0].values
        self.comment_pool = {sc: g[["review_comment_title", "review_comment_message"]].values
                             for sc, g in r.groupby("review_score")}
        self.p_comment = r.groupby("review_score").review_comment_message.apply(
            lambda x: x.notna().mean()).to_dict()

        # --- Pool khách hàng (để tạo khách quay lại mua)
        cu = c.drop_duplicates("customer_unique_id")
        self.pool_uid = list(cu.customer_unique_id.values)
        self.pool_zip = list(cu.customer_zip_code_prefix.values)
        self.pool_city = list(cu.customer_city.values)
        self.pool_state = list(cu.customer_state.values)

        self.products = pr.copy()
        self.sellers = s.copy()

    # Helper: lấy mẫu từ mảng thực nghiệm
    def sample(self, arr, n):
        return self.rng.choice(arr, n) if len(arr) else np.zeros(n)


# ---------------------------------------------------------------------------
# 3. Volume đơn hàng theo ngày: growth + weekday + mùa vụ + sự kiện
# ---------------------------------------------------------------------------
MONTH_FACTOR = {1: 0.95, 2: 0.90, 3: 1.00, 4: 0.97, 5: 1.05, 6: 0.98,
                7: 1.00, 8: 1.02, 9: 0.97, 10: 1.00, 11: 1.15, 12: 1.10}


def black_friday(year):
    nov = pd.date_range(f"{year}-11-01", f"{year}-11-30")
    return nov[nov.dayofweek == 4][3]  # thứ Sáu thứ 4 của tháng 11


def mothers_day(year):  # Ngày của Mẹ ở Brazil: Chủ nhật thứ 2 của tháng 5
    may = pd.date_range(f"{year}-05-01", f"{year}-05-31")
    return may[may.dayofweek == 6][1]


def event_factor(day):
    bf = black_friday(day.year)
    md = mothers_day(day.year)
    if day == bf:
        return 4.0, True
    if bf < day <= bf + pd.Timedelta(days=3):        # cuối tuần BF + Cyber Monday
        return 1.8, True
    if md - pd.Timedelta(days=7) <= day < md:
        return 1.3, False
    if day.month == 12 and 1 <= day.day <= 20:
        return 1.2, False
    if day.month == 12 and day.day >= 24:
        return 0.7, False
    return 1.0, False


# ---------------------------------------------------------------------------
# 4. Bổ sung sản phẩm & seller mới mỗi tháng
# ---------------------------------------------------------------------------
def add_new_products(pf, n, month_start, rng):
    lst = pf.listing
    tmpl = lst.sample(n, weights="w", replace=True, random_state=rng.integers(1e9))
    new_pid = hexid(rng, n)
    is_new_seller = rng.random(n) < NEW_SELLER_SHARE
    n_ns = int(is_new_seller.sum())
    new_sid = hexid(rng, n_ns)
    seller_ids = tmpl.seller_id.values.copy()
    seller_ids[is_new_seller] = new_sid

    # Sellers mới
    zi = rng.choice(len(pf.sell_zip), n_ns, p=pf.sell_zip_p)
    new_sellers = pd.DataFrame({
        "seller_id": new_sid, "seller_zip_code_prefix": pf.sell_zip[zi],
        "seller_city": pf.sell_zip_city[zi], "seller_state": pf.sell_zip_state[zi]})

    # Sản phẩm mới: clone thuộc tính từ sản phẩm mẫu cùng category + nhiễu nhẹ
    base = pf.products.set_index("product_id").reindex(tmpl.product_id.values).reset_index()
    base["product_id"] = new_pid
    for col, sd in [("product_weight_g", 0.15), ("product_length_cm", 0.08),
                    ("product_height_cm", 0.08), ("product_width_cm", 0.08)]:
        base[col] = (base[col] * rng.lognormal(0, sd, n)).round()
    base["product_photos_qty"] = np.clip(base.product_photos_qty.fillna(1)
                                         + rng.integers(-1, 2, n), 1, 20)
    new_products = base[pf.products.columns]

    new_listing = pd.DataFrame({
        "product_id": new_pid, "seller_id": seller_ids,
        "product_category_name": tmpl.product_category_name.values,
        "w": np.maximum(1, np.round(lst.w.median())),
        "base_price": (tmpl.base_price.values * rng.lognormal(0, 0.15, n)).round(2)})
    pf.listing = pd.concat([lst, new_listing], ignore_index=True)
    pf.products = pd.concat([pf.products, new_products], ignore_index=True)
    pf.sellers = pd.concat([pf.sellers, new_sellers], ignore_index=True)
    pf.weight_by_product = pf.products.set_index("product_id").product_weight_g
    return new_products, new_sellers


# ---------------------------------------------------------------------------
# 5. Sinh dữ liệu cho 1 tháng
# ---------------------------------------------------------------------------
def gen_month(pf, month_start, month_end, cfg, rng, snapshot):
    days = pd.date_range(month_start, month_end, freq="D")
    years = (month_start - cfg.start).days / 365.25
    counts, promo = [], []
    for d in days:
        ef, is_promo = event_factor(d)
        lam = cfg.orders_per_day * (1 + cfg.growth) ** years * pf.dow_factor[d.dayofweek] \
            * MONTH_FACTOR[d.month] * ef
        k = rng.poisson(lam)
        counts.append(k)
        promo += [is_promo] * k
    n = int(sum(counts))
    promo = np.array(promo, dtype=bool)
    day_arr = np.repeat(days.values, counts)
    secs = rng.choice(24, n, p=pf.hour_p) * 3600 + rng.integers(0, 3600, n)
    purchase = pd.to_datetime(day_arr) + pd.to_timedelta(secs, unit="s")

    # ---- 5.1 Khách hàng: mới hoặc quay lại; customer_id mới cho mỗi đơn (đúng như Olist)
    order_id = hexid(rng, n)
    customer_id = hexid(rng, n)
    repeat = rng.random(n) < REPEAT_RATE
    uid = np.empty(n, dtype=object)
    zp = np.empty(n, dtype=object)
    city = np.empty(n, dtype=object)
    state = np.empty(n, dtype=object)
    ridx = np.where(repeat)[0]
    pick = rng.integers(0, len(pf.pool_uid), len(ridx))
    for i, j in zip(ridx, pick):
        if rng.random() < MOVE_RATE:  # khách chuyển nhà -> đổi địa chỉ
            z = rng.choice(len(pf.cust_zip), p=pf.cust_zip_p)
            pf.pool_zip[j], pf.pool_city[j], pf.pool_state[j] = \
                pf.cust_zip[z], pf.cust_zip_city[z], pf.cust_zip_state[z]
        uid[i], zp[i], city[i], state[i] = pf.pool_uid[j], pf.pool_zip[j], pf.pool_city[j], pf.pool_state[j]
    nidx = np.where(~repeat)[0]
    z = rng.choice(len(pf.cust_zip), len(nidx), p=pf.cust_zip_p)
    new_uid = hexid(rng, len(nidx))
    uid[nidx], zp[nidx] = new_uid, pf.cust_zip[z]
    city[nidx], state[nidx] = pf.cust_zip_city[z], pf.cust_zip_state[z]
    pf.pool_uid += list(new_uid)
    pf.pool_zip += list(pf.cust_zip[z])
    pf.pool_city += list(pf.cust_zip_city[z])
    pf.pool_state += list(pf.cust_zip_state[z])
    customers = pd.DataFrame({"customer_id": customer_id, "customer_unique_id": uid,
                              "customer_zip_code_prefix": zp, "customer_city": city,
                              "customer_state": state})

    # ---- 5.2 Items: chọn category theo mùa -> listing (product, seller) theo độ phổ biến
    lst = pf.listing.reset_index(drop=True)
    cat_p = pf.cat_month.loc[month_start.month]
    cats = rng.choice(cat_p.index.values, n, p=cat_p.values)
    first_listing = np.empty(n, dtype=np.int64)
    for cat, idx in pd.Series(np.arange(n)).groupby(cats):
        cand = lst.index[lst.product_category_name == cat].values
        if len(cand) == 0:
            cand = lst.index.values
        w = lst.w.values[cand].astype(float)
        first_listing[idx.values] = rng.choice(cand, len(idx), p=w / w.sum())
    k = rng.choice(pf.k_vals.index.values, n, p=pf.k_vals.values)

    seller_listings = lst.groupby("seller_id").indices
    rows_o, rows_l, rows_seq = [], [], []
    for i in range(n):
        li = first_listing[i]
        rows_o.append(i); rows_l.append(li); rows_seq.append(1)
        if k[i] > 1:
            same = rng.random() < pf.p_same_product
            pool = seller_listings.get(lst.seller_id.values[li], [li])
            for s_ in range(2, k[i] + 1):
                rows_o.append(i); rows_seq.append(s_)
                rows_l.append(li if same else rng.choice(pool))
    rows_o, rows_l = np.array(rows_o), np.array(rows_l)
    items = pd.DataFrame({
        "order_idx": rows_o, "order_id": order_id[rows_o], "order_item_id": rows_seq,
        "product_id": lst.product_id.values[rows_l], "seller_id": lst.seller_id.values[rows_l]})

    # Giá: base price * lạm phát * nhiễu; giảm giá dịp Black Friday
    infl = (1 + INFLATION_PER_YEAR) ** ((month_start - pd.Timestamp("2018-01-01")).days / 365.25)
    price = lst.base_price.values[rows_l] * infl * rng.lognormal(0, 0.08, len(rows_l))
    disc = promo[rows_o] & (rng.random(len(rows_l)) < 0.6)
    price[disc] *= 1 - rng.uniform(0.1, 0.3, disc.sum())
    # Cùng sản phẩm trong 1 đơn -> cùng giá
    items["price"] = np.round(np.clip(price, 0.85, None), 2)
    items["price"] = items.groupby(["order_id", "product_id"]).price.transform("first")

    # Freight theo cân nặng + khoảng cách seller -> customer
    sell_zip = pf.sellers.set_index("seller_id").seller_zip_code_prefix
    sell_state = pf.sellers.set_index("seller_id").seller_state
    szip = items.seller_id.map(sell_zip).values
    czip = zp[rows_o]
    s_ll = pf.geo.reindex(szip)
    c_ll = pf.geo.reindex(czip)
    for ll, st_ in [(s_ll, items.seller_id.map(sell_state).values), (c_ll, state[rows_o])]:
        miss = ll.lat.isna().values
        cen = pf.state_centroid.reindex(st_[miss])
        ll.loc[miss, "lat"] = cen.lat.values
        ll.loc[miss, "lng"] = cen.lng.values
    dist = haversine_km(s_ll.lat.values, s_ll.lng.values, c_ll.lat.values, c_ll.lng.values)
    dist = np.nan_to_num(dist, nan=np.nanmedian(dist) if np.isfinite(dist).any() else 500)
    wkg = items.product_id.map(pf.weight_by_product).fillna(1000).values / 1000
    a, b, c_ = pf.freight_coef
    fr = np.clip(a + b * wkg + c_ * dist / 100, 5, None) * rng.lognormal(0, pf.freight_sigma, len(items))
    items["freight_value"] = np.round(fr, 2)

    # ---- 5.3 Payment type + timeline đơn hàng
    pay_type = rng.choice(pf.pay_types, n, p=pf.pay_p)
    appr = np.empty(n)
    for t in np.unique(pay_type):
        m = pay_type == t
        appr[m] = pf.sample(pf.approve_s.get(t, pf.approve_all), m.sum())
    approved = purchase + pd.to_timedelta(appr, unit="s")
    carrier = approved + pd.to_timedelta(pf.sample(pf.handling_s, n), unit="s")

    first_seller_state = items[items.order_item_id == 1].sort_values("order_idx") \
        .seller_id.map(sell_state).values
    transit = np.empty(n)
    key_df = pd.DataFrame({"ss": first_seller_state, "cs": state})
    for (ss, cs), g in key_df.groupby(["ss", "cs"], dropna=False):
        arr = pf.transit_pair.get((ss, cs), pf.transit_state.get(cs, pf.transit_all))
        transit[g.index.values] = pf.sample(arr, len(g))
    delivered = carrier + pd.to_timedelta(transit, unit="s")
    est_days = np.empty(n)
    for cs, g in key_df.groupby("cs"):
        est_days[g.index.values] = pf.sample(pf.est_state.get(cs, pf.est_all), len(g))
    estimated = purchase.normalize() + pd.to_timedelta(est_days, unit="D")

    orders = pd.DataFrame({"order_id": order_id, "customer_id": customer_id,
                           "order_purchase_timestamp": purchase, "order_approved_at": approved,
                           "order_delivered_carrier_date": carrier,
                           "order_delivered_customer_date": delivered,
                           "order_estimated_delivery_date": estimated})
    shipping_limit = approved[rows_o] + pd.to_timedelta(pf.sample(pf.ship_limit_s, len(items)), unit="s")
    items["shipping_limit_date"] = shipping_limit

    # ---- 5.4 Trạng thái đơn nhất quán với timeline & snapshot
    u = rng.random(n)
    status = np.full(n, "delivered", dtype=object)
    canceled = u < pf.p_canceled
    unavailable = (u >= pf.p_canceled) & (u < pf.p_canceled + pf.p_unavailable)
    status[canceled], status[unavailable] = "canceled", "unavailable"
    orders.loc[canceled | unavailable, ["order_delivered_carrier_date",
                                        "order_delivered_customer_date"]] = pd.NaT
    canceled_unpaid = canceled & (rng.random(n) < 0.3)
    orders.loc[canceled_unpaid, "order_approved_at"] = pd.NaT
    normal = ~(canceled | unavailable)
    o_ = orders
    st_shipped = normal & (o_.order_delivered_customer_date > snapshot).values \
        & (o_.order_delivered_carrier_date <= snapshot).values
    st_invoiced = normal & (o_.order_delivered_carrier_date > snapshot).values \
        & (o_.order_approved_at <= snapshot).values
    st_created = normal & (o_.order_approved_at > snapshot).values
    status[st_shipped], status[st_invoiced], status[st_created] = "shipped", "invoiced", "created"
    orders.loc[st_shipped | st_invoiced | st_created, "order_delivered_customer_date"] = pd.NaT
    orders.loc[st_invoiced | st_created, "order_delivered_carrier_date"] = pd.NaT
    orders.loc[st_created, "order_approved_at"] = pd.NaT
    orders.insert(2, "order_status", status)

    # ---- 5.5 Payments: tổng thanh toán = tổng (price + freight) của đơn
    order_value = items.groupby("order_idx")[["price", "freight_value"]].sum().sum(axis=1) \
        .reindex(range(n)).values
    pay_rows = []
    bucket = pd.cut(order_value, [0, 50, 100, 200, 500, 1000, np.inf], labels=False)
    combo = (pay_type == "credit_card") & (rng.random(n) < pf.p_voucher_combo)
    for i in range(n):
        v = round(float(order_value[i]), 2)
        if combo[i]:
            vv = round(v * rng.uniform(0.1, 0.5), 2)
            pay_rows.append((order_id[i], 1, "voucher", 1, vv))
            inst = int(pf.sample(pf.inst_by_bucket.get(bucket[i], [1]), 1)[0])
            pay_rows.append((order_id[i], 2, "credit_card", inst, round(v - vv, 2)))
        else:
            inst = int(pf.sample(pf.inst_by_bucket.get(bucket[i], [1]), 1)[0]) \
                if pay_type[i] == "credit_card" else 1
            pay_rows.append((order_id[i], 1, pay_type[i], inst, v))
    payments = pd.DataFrame(pay_rows, columns=["order_id", "payment_sequential", "payment_type",
                                               "payment_installments", "payment_value"])

    # Đơn 'unavailable' ở Olist không có item (seller hết hàng) -> bỏ item
    items = items[~unavailable[items.order_idx.values]]

    # ---- 5.6 Reviews: điểm phụ thuộc giao đúng hạn hay trễ
    late = (orders.order_delivered_customer_date.dt.normalize() > orders.order_estimated_delivery_date).values
    is_deliv = (status == "delivered")
    overdue = (~is_deliv) & (orders.order_estimated_delivery_date < snapshot).values
    has_review = (is_deliv | overdue | canceled) & (rng.random(n) < REVIEW_RATE)
    grp = np.where(is_deliv & ~late, "ontime", np.where(is_deliv & late, "late", "not_delivered"))
    score = np.zeros(n, dtype=int)
    for gname in ["ontime", "late", "not_delivered"]:
        m = (grp == gname) & has_review
        sp = pf.score_p[gname]
        score[m] = rng.choice(sp.index.values, m.sum(), p=sp.values / sp.values.sum())
    base_day = orders.order_delivered_customer_date.dt.normalize().fillna(
        orders.order_estimated_delivery_date + pd.Timedelta(days=1))
    created = base_day + pd.to_timedelta(pf.sample(pf.review_lag_d, n), unit="D")
    answered = created + pd.to_timedelta(pf.sample(pf.answer_s, n), unit="s")
    has_review &= (created <= snapshot).values
    idx = np.where(has_review)[0]
    titles, msgs = [], []
    for i in idx:
        sc = score[i]
        if rng.random() < pf.p_comment.get(sc, 0.4) and len(pf.comment_pool.get(sc, [])):
            t, m_ = pf.comment_pool[sc][rng.integers(len(pf.comment_pool[sc]))]
        else:
            t, m_ = None, None
        titles.append(t); msgs.append(m_)
    reviews = pd.DataFrame({
        "review_id": hexid(rng, len(idx)), "order_id": order_id[idx], "review_score": score[idx],
        "review_comment_title": titles, "review_comment_message": msgs,
        "review_creation_date": created.values[idx], "review_answer_timestamp": answered.values[idx]})

    items = items.drop(columns="order_idx")[["order_id", "order_item_id", "product_id", "seller_id",
                                             "shipping_limit_date", "price", "freight_value"]]
    return dict(orders=orders, customers=customers, items=items, payments=payments, reviews=reviews)


# ---------------------------------------------------------------------------
# 6. Bơm lỗi dữ liệu có kiểm soát (phục vụ bài Glue Data Quality)
# ---------------------------------------------------------------------------
def inject_dirty(t, rate, rng):
    if rate <= 0:
        return t, {}
    log = defaultdict(int)

    def pick(df, r=rate):
        return df.sample(frac=r, random_state=int(rng.integers(1e9))).index

    o = t["orders"]
    dup = o.loc[pick(o, rate / 2)]
    log["orders.duplicate_rows"] = len(dup)
    ix = pick(o)
    m = o.loc[ix, "order_delivered_customer_date"].notna()
    ix = ix[m.values]
    o.loc[ix, "order_delivered_customer_date"] = o.loc[ix, "order_purchase_timestamp"] - pd.Timedelta(days=2)
    log["orders.delivered_before_purchase"] = len(ix)
    ix = pick(o)
    o.loc[ix, "order_status"] = o.loc[ix, "order_status"].str.upper()
    log["orders.status_uppercase"] = len(ix)
    t["orders"] = pd.concat([o, dup], ignore_index=True)

    it = t["items"]
    ix = pick(it)
    it.loc[ix, "price"] = -it.loc[ix, "price"]
    log["order_items.negative_price"] = len(ix)
    ix = pick(it)
    it.loc[ix, "seller_id"] = None
    log["order_items.null_seller_id"] = len(ix)

    r = t["reviews"]
    ix = pick(r)
    r.loc[ix, "review_score"] = rng.choice([0, 6], len(ix))
    log["order_reviews.score_out_of_range"] = len(ix)

    c = t["customers"]
    ix = pick(c)
    c.loc[ix, "customer_state"] = c.loc[ix, "customer_state"].str.lower()
    log["customers.state_lowercase"] = len(ix)
    return t, dict(log)


# ---------------------------------------------------------------------------
# 7. Ghi file
# ---------------------------------------------------------------------------
COLS = {
    "orders": ["order_id", "customer_id", "order_status"] + ORDER_TS,
    "customers": ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                  "customer_city", "customer_state"],
    "items": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date",
              "price", "freight_value"],
    "payments": ["order_id", "payment_sequential", "payment_type", "payment_installments",
                 "payment_value"],
    "reviews": ["review_id", "order_id", "review_score", "review_comment_title",
                "review_comment_message", "review_creation_date", "review_answer_timestamp"],
}


def write(df, out, table, ingest_date, tag):
    d = os.path.join(out, OUT_NAME[table], f"ingest_date={ingest_date}")
    os.makedirs(d, exist_ok=True)
    df = df.copy()
    for col in df.columns:
        if np.issubdtype(df[col].dtype, np.datetime64):
            df[col] = fmt_ts(df[col])
    df.to_csv(os.path.join(d, f"{OUT_NAME[table]}_{tag}.csv"), index=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--start", default="2018-11-01")
    ap.add_argument("--end", default="2020-12-31")
    ap.add_argument("--orders-per-day", type=float, default=1500)
    ap.add_argument("--growth", type=float, default=0.30)
    ap.add_argument("--dirty-rate", type=float, default=0.005)
    ap.add_argument("--seed", type=int, default=42)
    cfg = ap.parse_args()
    cfg.start, cfg.end = pd.Timestamp(cfg.start), pd.Timestamp(cfg.end)
    snapshot = cfg.end + pd.Timedelta(days=1)

    rng = np.random.default_rng(cfg.seed)
    print("Loading source ...")
    pf = Profile(load(cfg.src), rng)
    print("Profiling done. Generating ...")

    total = defaultdict(int)
    for ms in pd.date_range(cfg.start, cfg.end, freq="MS"):
        me = min(ms + pd.offsets.MonthEnd(0), cfg.end)
        ingest = (me + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
        tag = ms.strftime("%Y%m")
        new_products, new_sellers = add_new_products(pf, NEW_PRODUCTS_PER_MONTH, ms, rng)
        t = gen_month(pf, ms, me, cfg, rng, snapshot)
        t, log = inject_dirty(t, cfg.dirty_rate, rng)
        t["products"], t["sellers"] = new_products, new_sellers
        for name, df in t.items():
            cols = COLS.get(name, df.columns)
            write(df[cols], cfg.out, name, ingest, tag)
            total[name] += len(df)
        print(f"{tag}: orders={len(t['orders']):,} items={len(t['items']):,} dirty={log}")
    print("TOTAL:", dict(total))


if __name__ == "__main__":
    main()
```

</details>

&nbsp;

### 4.7. Validate dữ liệu sinh ra có "giống thật" không

Chạy script nhỏ sau để so sánh dữ liệu gốc và dữ liệu sinh ra. Học viên **phải** đính kèm kết quả này trong báo cáo.

```py
# validate_enrich.py
import glob
import pandas as pd

def read_gen(t):
    return pd.concat(pd.read_csv(f) for f in glob.glob(f"./output/{t}/*/*.csv"))

src_o = pd.read_csv("./data/olist/olist_orders_dataset.csv",
                    parse_dates=["order_purchase_timestamp", "order_delivered_customer_date",
                                 "order_estimated_delivery_date"])
gen_o = read_gen("orders")
for c in ["order_purchase_timestamp", "order_delivered_customer_date", "order_estimated_delivery_date"]:
    gen_o[c] = pd.to_datetime(gen_o[c])

def profile(o, name):
    d = o[o.order_status.str.lower() == "delivered"].copy()
    d["days"] = (d.order_delivered_customer_date - d.order_purchase_timestamp).dt.days
    d["late"] = d.order_delivered_customer_date.dt.normalize() > d.order_estimated_delivery_date
    print(f"== {name}")
    print("  status share :", o.order_status.str.lower().value_counts(normalize=True).round(3).head(4).to_dict())
    print("  avg delivery days:", round(d.days.mean(), 1), "| late rate:", round(d.late.mean(), 3))

profile(src_o, "SOURCE")
profile(gen_o, "GENERATED")

# Review score theo đúng hạn / trễ
src_r = pd.read_csv("./data/olist/olist_order_reviews_dataset.csv")
gen_r = read_gen("order_reviews")
for name, o, r in [("SOURCE", src_o, src_r), ("GENERATED", gen_o, gen_r)]:
    m = r.merge(o, on="order_id")
    m = m[m.order_status.str.lower() == "delivered"]
    m["late"] = pd.to_datetime(m.order_delivered_customer_date).dt.normalize() > \
        pd.to_datetime(m.order_estimated_delivery_date)
    print(name, "avg score on-time vs late:",
          m[m.review_score.between(1, 5)].groupby("late").review_score.mean().round(2).to_dict())

# Payment mix
src_p = pd.read_csv("./data/olist/olist_order_payments_dataset.csv")
gen_p = read_gen("order_payments")
print("payment mix SOURCE   :", src_p.payment_type.value_counts(normalize=True).round(3).to_dict())
print("payment mix GENERATED:", gen_p.payment_type.value_counts(normalize=True).round(3).to_dict())

# Tổng số đơn theo tháng (phải thấy tăng trưởng + đỉnh tháng 11)
print(gen_o.groupby(gen_o.order_purchase_timestamp.dt.to_period("M")).size())
```

**Checklist "giống thật":**

- [ ] Tỉ trọng `order_status`, payment mix xấp xỉ dữ liệu gốc.  
- [ ] Avg delivery days và late rate cùng "tầm" với dữ liệu gốc.  
- [ ] Avg review score của đơn giao trễ **thấp hơn rõ rệt** đơn giao đúng hạn.  
- [ ] Số đơn theo tháng tăng dần theo năm, **đỉnh vào tháng 11** (Black Friday).  
- [ ] Σ `payment_value` của mỗi đơn \= Σ(`price` \+ `freight_value`) (trừ các dòng bị bơm lỗi).  
- [ ] Có `customer_unique_id` xuất hiện ở nhiều batch khác nhau (khách quay lại).

### 4.8. Giới hạn của generator (nói rõ với học viên)

- Mỗi đơn chỉ xuất hiện **1 lần** ở batch tháng mua (snapshot cuối tháng). Hệ thống thật sẽ gửi lại đơn khi đổi trạng thái (CDC) – pipeline của chúng ta **vẫn được thiết kế để xử lý** trường hợp này (dedup theo `ingest_date` mới nhất, xem Phase 4).  
- Review được gửi cùng batch với đơn (đơn giản hóa; thực tế review có thể đến muộn – *late-arriving data*).  
- Comment review được lấy lại từ pool comment gốc – phù hợp mục đích đào tạo, không dùng cho mục đích thương mại (license CC BY-NC-SA).

---

## 5\. Kiến trúc & công nghệ sử dụng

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

## 6\. Phase 0 – Chuẩn bị môi trường AWS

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

**Vì sao:** Glue job chạy "dưới danh nghĩa" role này. `AWSGlueServiceRole` cho quyền Glue/CloudWatch/Data Catalog; inline policy cho quyền đọc/ghi đúng bucket của project và gọi Redshift Data API ở Phase 7\.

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

## 7\. Phase 1 – Ingest dữ liệu vào S3 Raw zone

> **Mục tiêu:** đưa dữ liệu nguồn lên S3 theo đúng layout `raw/olist/<table>/ingest_date=YYYY-MM-DD/`.

### 7.1. Vì sao layout như vậy?

- **1 folder \= 1 bảng**: crawler/Spark coi mỗi folder là 1 table.  
- **`ingest_date=...`** (Hive-style partition): mỗi batch tách biệt → reprocess đúng batch, xóa đúng batch, biết dữ liệu đến khi nào (lineage).  
- **Không đổi tên cột, không sửa nội dung** ở raw: nếu logic ETL sai, ta luôn có bản gốc để chạy lại.

### 7.2. Initial load – dữ liệu Olist gốc

Coi toàn bộ dữ liệu gốc là batch `ingest_date=2018-11-01`:

```sh
export BUCKET=olist-de-123456789012-tvd
export D=2018-11-01
SRC=./data/olist

declare -A MAP=(
  [orders]=olist_orders_dataset.csv
  [customers]=olist_customers_dataset.csv
  [order_items]=olist_order_items_dataset.csv
  [order_payments]=olist_order_payments_dataset.csv
  [order_reviews]=olist_order_reviews_dataset.csv
  [products]=olist_products_dataset.csv
  [sellers]=olist_sellers_dataset.csv
  [geolocation]=olist_geolocation_dataset.csv
  [product_category_name_translation]=product_category_name_translation.csv
)
for t in "${!MAP[@]}"; do
  aws s3 cp "$SRC/${MAP[$t]}" "s3://$BUCKET/raw/olist/$t/ingest_date=$D/${MAP[$t]}"
done
```

> Windows (PowerShell): dùng `aws s3 cp` tương tự cho từng file, hoặc chạy trong WSL / Git Bash.

### 7.3. Incremental batches – dữ liệu synthetic

Output của generator đã đúng layout, chỉ cần sync:

```sh
aws s3 sync ./output "s3://$BUCKET/raw/olist/"
```

> **Mô phỏng thực tế:** đừng upload hết 26 tháng một lúc khi đang phát triển. Upload initial load \+ 2–3 batch đầu để phát triển & test job; các batch còn lại upload dần để **thấy pipeline incremental hoạt động** (Phase 9 có script backfill).

```sh
# Ví dụ chỉ upload batch tháng 11/2018
aws s3 sync ./output "s3://$BUCKET/raw/olist/" --exclude "*" --include "*ingest_date=2018-12-01/*"
```

### 7.4. Kiểm tra

```sh
aws s3 ls s3://$BUCKET/raw/olist/ --recursive --human-readable --summarize | tail -5
aws s3 ls s3://$BUCKET/raw/olist/orders/
```

---

## 8\. Phase 2 – Data Catalog & khám phá Raw bằng Athena

> **Mục tiêu:** "nhìn" được dữ liệu raw bằng SQL để **hiểu dữ liệu trước khi viết ETL** (profiling).

### 8.1. Tạo CSV classifier

Glue → Data Catalog → **Classifiers** → Add classifier:

- Name: `olist_csv` · Type: **CSV** · Delimiter: `,` · Quote symbol: `"` · Column headings: **Has headings**

**Vì sao:** classifier mặc định đôi khi đoán sai header (khi mọi cột đều là string) → tên cột thành `col0, col1...`.

### 8.2. Tạo crawler cho Raw

Glue → **Crawlers** → Create:

| Thiết lập | Giá trị |
| :---- | :---- |
| Name | `<account_id>_olist_raw_crawler` |
| Data source | S3: `s3://<bucket>/raw/olist/` |
| Classifier | `olist_csv` |
| IAM role | `OlistGlueRole` |
| Target database | `olist_raw` |
| Schedule | On demand |
| Advanced → *Create a single schema for each S3 path* | để mặc định |

Run crawler → kết quả: 9 bảng trong `olist_raw`, mỗi bảng có partition key `ingest_date`.

> Khi upload batch mới, cần **chạy lại crawler** (hoặc `MSCK REPAIR TABLE olist_raw.orders;` trong Athena) để Catalog biết partition mới.

### 8.3. Khám phá dữ liệu bằng Athena

Mở Athena (workgroup `olist-wg`, database `olist_raw`). Các query sau giúp học viên **tự phát hiện** các vấn đề chất lượng:

```sql
-- 1. Số dòng theo batch
SELECT ingest_date, count(*) AS n
FROM olist_raw.orders
GROUP BY ingest_date ORDER BY ingest_date;

-- 2. Trạng thái đơn: có giá trị viết hoa không chuẩn?
SELECT order_status, count(*) FROM olist_raw.orders GROUP BY 1 ORDER BY 2 DESC;

-- 3. Trùng order_id?
SELECT order_id, count(*) c FROM olist_raw.orders GROUP BY 1 HAVING count(*) > 1 LIMIT 20;

-- 4. Đơn giao trước khi mua? (crawler để kiểu string → cần cast)
SELECT count(*)
FROM olist_raw.orders
WHERE try_cast(order_delivered_customer_date AS timestamp)
    < try_cast(order_purchase_timestamp AS timestamp);

-- 5. Giá âm / bằng 0
SELECT count(*) FROM olist_raw.order_items WHERE try_cast(price AS double) <= 0;

-- 6. Zip prefix bị mất số 0 đầu
SELECT length(cast(customer_zip_code_prefix AS varchar)) AS len, count(*)
FROM olist_raw.customers GROUP BY 1;

-- 7. Geolocation: nhiều toạ độ cho 1 zip
SELECT geolocation_zip_code_prefix, count(*) c
FROM olist_raw.geolocation GROUP BY 1 ORDER BY c DESC LIMIT 10;

-- 8. Review score ngoài khoảng 1..5
SELECT review_score, count(*) FROM olist_raw.order_reviews GROUP BY 1 ORDER BY 1;
```

> **Bảng `order_reviews` trên Athena có thể bị lệch cột**: comment chứa ký tự xuống dòng bên trong dấu ngoặc kép, mà SerDe CSV của Athena đọc theo từng dòng vật lý. Đây là **lý do thực tế** để không phân tích trực tiếp trên raw CSV: Spark (Glue) đọc được với `multiLine=true`, và từ Silver trở đi dữ liệu ở dạng Parquet nên không còn vấn đề này.

### 8.4. Ghi lại "Data Profiling Report"

Học viên lập bảng tổng hợp vấn đề phát hiện được → **đây chính là đầu vào để viết rule Data Quality ở Phase 3**:

| Bảng | Vấn đề | Số dòng | Loại | Hướng xử lý |
| :---- | :---- | :---- | :---- | :---- |
| orders | Trùng order\_id | ... | Duplicate | Dedup |
| orders | Status viết hoa | ... | Fixable | `lower(trim())` |
| orders | Delivered \< purchase | ... | Invalid | Quarantine |
| order\_items | Giá ≤ 0 | ... | Invalid | Quarantine |
| order\_items | seller\_id null | ... | Invalid | Quarantine |
| order\_reviews | Score ∉ \[1..5\] | ... | Invalid | Quarantine |
| customers | State viết thường | ... | Fixable | `upper(trim())` |
| customers/sellers/geo | Zip mất số 0 | ... | Fixable | `lpad(...,5,'0')` |

**Nguyên tắc phân loại lỗi (rất quan trọng):**

1. **Fixable** (sửa được mà không đoán): chuẩn hóa ở Silver.  
2. **Duplicate**: loại bỏ, nhưng **đếm lại** để reconcile.  
3. **Invalid** (không thể sửa mà không bịa dữ liệu): đưa vào Quarantine, không được tự "sửa" (ví dụ đổi giá âm thành dương là **bịa dữ liệu**).

---

## 9\. Phase 3 – Glue ETL: Raw → Silver \+ Glue Data Quality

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

Glue → ETL jobs → **Script editor** → Engine: Spark → *Start fresh* → dán code ở mục 9.5. Tab **Job details**:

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

## 10\. Phase 4 – Data Modeling & Glue ETL: Silver → Gold

> **Mục tiêu:** thiết kế Star Schema xuất phát **từ câu hỏi nghiệp vụ** (mục 3), sau đó viết job `<account_id>_olist_silver_to_gold`.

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

Giống Phase 3 (Spark, Glue 4.0+, G.1X, 2–5 workers, bookmark Disable). Job parameters:

| Key | Value |
| :---- | :---- |
| `--bucket` | `olist-de-123456789012-tvd` |
| `--ingest_date` | `2018-11-01` |

Trước khi chạy lần đầu, Glue database `olist_gold` phải tồn tại (đã tạo ở Phase 0).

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
7. **Thứ tự cột trong `select` là hợp đồng với Redshift**: COPY Parquet map theo thứ tự cột, nên DDL Redshift ở Phase 7 phải khớp **đúng thứ tự** (cột partition `order_ym` không nằm trong file Parquet).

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

## 11\. Phase 5 – Glue Data Quality trên Data Catalog (DQ at rest)

> **Mục tiêu:** bổ sung lớp kiểm tra thứ 2 **trên dữ liệu đã lưu**, phát hiện vấn đề mà kiểm tra từng batch không thấy được.

### 11.1. DQ in transit vs DQ at rest

|  | DQ in transit (Phase 3\) | DQ at rest (Phase 5\) |
| :---- | :---- | :---- |
| Chạy ở đâu | Bên trong Glue ETL job | Trên bảng của Data Catalog |
| Phạm vi | 1 batch | Toàn bộ bảng (mọi partition) hoặc partition chọn lọc |
| Mạnh về | Chặn dòng lỗi trước khi publish | Kiểm tra toàn cục: trùng **giữa** các batch, phân phối bất thường, toàn vẹn sau tổng hợp |
| Ví dụ | Giá âm, score ngoài khoảng | `order_id` trùng giữa 2 batch, review trung bình tụt bất thường |

### 11.2. Tạo ruleset trên Catalog

Glue → Data Catalog → Tables → `olist_gold.fact_orders` → tab **Data quality** → *Create data quality rules* (có thể bấm **Recommend rules** để Glue gợi ý rule dựa trên thống kê dữ liệu, sau đó chỉnh lại):

```
Rules = [
    RowCount > 0,
    IsComplete "order_id",
    IsUnique "order_id",
    IsComplete "purchase_date_key",
    Completeness "customer_sk" > 0.99,
    ColumnValues "order_status" in ["delivered","shipped","canceled","unavailable","invoiced","processing","created","approved"],
    ColumnValues "order_value" >= 0,
    CustomSql "select count(*) from primary where delivery_days < 0 or delivery_days > 220" = 0,
    Mean "review_score" between 3.5 and 4.8,
    Completeness "delivered_ts" > 0.85
]
```

Ruleset cho `olist_gold.fact_order_items`:

```
Rules = [
    RowCount > 0,
    IsComplete "product_id",
    IsComplete "seller_id",
    ColumnValues "price" > 0,
    ColumnValues "freight_value" >= 0,
    CustomSql "select count(*) from primary where item_total <> price + freight_value" = 0
]
```

Ruleset cho `olist_gold.dim_customer`:

```
Rules = [
    IsUnique "customer_sk",
    IsComplete "customer_unique_id",
    ColumnValues "region" in ["N","NE","CO","SE","S"],
    CustomSql "select count(*) from (select customer_unique_id from primary where is_current = true group by customer_unique_id having count(*) <> 1)" = 0
]
```

**Giải thích một số rule:**

- `IsUnique "order_id"` trên **toàn bảng** bắt được trường hợp dedup sai giữa các batch.  
- `Mean "review_score" between 3.5 and 4.8`: rule **thống kê** – nếu review trung bình tụt đột ngột, có thể là lỗi dữ liệu (map sai cột) hoặc vấn đề nghiệp vụ thật → cần người xem.  
- `CustomSql`: viết SQL tùy ý trên bảng (`primary` là bảng đang kiểm tra) cho các rule nhiều cột.  
- `CustomSql ... delivery_days < 0 or > 220`: chỉ kiểm tra đơn đã giao (đơn chưa giao có `delivery_days` NULL, điều kiện so sánh với NULL không đếm). Lưu ý thêm: `between` trong DQDL là **khoảng mở** (không bao gồm 2 đầu mút).

### 11.3. Chạy & đặt lịch

Trong tab Data quality → *Run* → chọn IAM role `OlistGlueRole` → có thể đặt **schedule** (ví dụ hằng ngày). Kết quả: **Data quality score** (% rule đạt) \+ chi tiết từng rule. Có thể bật publish kết quả lên CloudWatch/EventBridge để gửi cảnh báo.

---

## 12\. Phase 6 – Phân tích & kiểm thử bằng Athena

> **Mục tiêu:** trả lời câu hỏi nghiệp vụ trực tiếp trên Gold, đồng thời tạo **"số liệu chuẩn"** để đối chiếu với Redshift & Power BI sau này.

### 12.1. Partition pruning – thấy tận mắt

```sql
-- Query A: không lọc partition
SELECT sum(order_value) FROM olist_gold.fact_orders;

-- Query B: lọc partition
SELECT sum(order_value) FROM olist_gold.fact_orders WHERE order_ym = '2019-11';
```

So sánh **"Data scanned"** của 2 query (hiển thị dưới kết quả). Query B chỉ đọc 1 partition → rẻ hơn, nhanh hơn. Đây là lý do thiết kế partition `order_ym` ở Gold.

### 12.2. Query phân tích nghiệp vụ

```sql
-- Q1. Doanh thu & tăng trưởng theo tháng (MoM)
WITH m AS (
  SELECT order_ym, count(*) AS orders, sum(items_value) AS gmv, sum(order_value) AS order_value
  FROM olist_gold.fact_orders
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY order_ym)
SELECT order_ym, orders, gmv,
       round(order_value / orders, 2) AS aov,
       round(100.0 * (gmv - lag(gmv) OVER (ORDER BY order_ym))
             / lag(gmv) OVER (ORDER BY order_ym), 1) AS gmv_mom_pct
FROM m ORDER BY order_ym;

-- Q2. Top 10 category theo GMV năm 2019
SELECT p.category_en, sum(f.price) AS gmv, count(DISTINCT f.order_id) AS orders
FROM olist_gold.fact_order_items f
JOIN olist_gold.dim_product p ON f.product_id = p.product_id
WHERE f.order_ym BETWEEN '2019-01' AND '2019-12'
  AND f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1 ORDER BY gmv DESC LIMIT 10;

-- Q3. On-time rate & delivery days theo vùng/bang của khách
SELECT c.region, c.state,
       count(*) AS delivered_orders,
       round(100.0 * avg(CASE WHEN f.is_late THEN 0 ELSE 1 END), 1) AS on_time_pct,
       round(avg(f.delivery_days), 1) AS avg_delivery_days
FROM olist_gold.fact_orders f
JOIN olist_gold.dim_customer c ON f.customer_sk = c.customer_sk
WHERE f.is_delivered
GROUP BY 1, 2 ORDER BY on_time_pct;

-- Q4. Giao trễ ảnh hưởng review thế nào?
SELECT CASE WHEN delay_days <= 0 THEN 'on time'
            WHEN delay_days <= 3 THEN 'late 1-3d'
            WHEN delay_days <= 7 THEN 'late 4-7d'
            ELSE 'late >7d' END AS delay_bucket,
       count(*) AS orders,
       round(avg(review_score), 2) AS avg_score,
       round(100.0 * avg(CASE WHEN review_score <= 2 THEN 1 ELSE 0 END), 1) AS pct_1_2_star
FROM olist_gold.fact_orders
WHERE is_delivered AND review_score IS NOT NULL
GROUP BY 1 ORDER BY 1;

-- Q5. Payment mix & trả góp trung bình
SELECT payment_type, count(*) AS payments, round(sum(payment_value), 0) AS value,
       round(avg(payment_installments), 2) AS avg_installments
FROM olist_gold.fact_payments GROUP BY 1 ORDER BY value DESC;

-- Q6. Tuyến logistics hay trễ nhất (seller state -> customer state), tối thiểu 500 đơn
SELECT s.state AS seller_state, c.state AS customer_state, count(*) AS items,
       round(100.0 * avg(CASE WHEN f.is_late THEN 1 ELSE 0 END), 1) AS late_pct
FROM olist_gold.fact_order_items f
JOIN olist_gold.dim_seller s ON f.seller_id = s.seller_id
JOIN olist_gold.dim_customer c ON f.customer_sk = c.customer_sk
WHERE f.is_late IS NOT NULL
GROUP BY 1, 2 HAVING count(*) >= 500
ORDER BY late_pct DESC LIMIT 15;

-- Q7. Cohort retention: % khách quay lại mua ở tháng thứ N sau lần mua đầu
WITH first_buy AS (
  SELECT customer_unique_id, min(date_trunc('month', purchase_ts)) AS cohort
  FROM olist_gold.fact_orders GROUP BY 1),
act AS (
  SELECT DISTINCT f.customer_unique_id, fi.cohort,
         date_diff('month', fi.cohort, date_trunc('month', f.purchase_ts)) AS month_n
  FROM olist_gold.fact_orders f JOIN first_buy fi USING (customer_unique_id))
SELECT cohort, month_n, count(*) AS customers,
       round(100.0 * count(*) / max(count(*)) OVER (PARTITION BY cohort), 2) AS retention_pct
FROM act
WHERE cohort >= timestamp '2019-01-01' AND month_n <= 6
GROUP BY 1, 2 ORDER BY 1, 2;
```

### 12.3. Lưu "số liệu chuẩn" để reconcile

```sql
SELECT order_ym, count(*) AS orders, sum(order_value) AS order_value,
       sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_orders
FROM olist_gold.fact_orders
GROUP BY 1 ORDER BY 1;
```

Download kết quả CSV → dùng ở Phase 7 & 8: **số liệu ở Athena, Redshift và Power BI phải khớp nhau**.

> **Athena tips:** luôn lọc partition khi có thể; chỉ `SELECT` cột cần dùng (Parquet là columnar → bớt cột \= bớt dữ liệu scan); dùng `LIMIT` khi khám phá.

---

## 13\. Phase 7 – Load vào Redshift Serverless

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

> Thứ tự cột phải **khớp chính xác** thứ tự cột trong Parquet của Gold (mục 10.6) vì COPY Parquet ánh xạ theo vị trí cột.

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

So sánh với file "số liệu chuẩn" ở mục 12.3 → **mọi tháng phải khớp 100%**.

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

## 14\. Phase 8 – Dashboard với Power BI Desktop

> **Mục tiêu:** dashboard 5 trang trả lời các câu hỏi ở mục 3.1, số liệu khớp với Athena/Redshift.

### 14.1. Kết nối

1. Power BI Desktop → **Get data** → *More...* → **Database** → **Amazon Redshift** → Connect.  
2. **Server:** `olist-rs-wg.<account_id>.ap-southeast-1.redshift-serverless.amazonaws.com:5439` · **Database:** `dev`.  
3. **Data Connectivity mode: Import**.  
4. Credentials: chọn *Amazon Redshift* → user `bi_reader` \+ password.  
5. Navigator → chọn: `dim_date`, `dim_customer`, `dim_product`, `dim_seller`, `fact_orders`, `fact_order_items`, `fact_payments`, `fact_reviews`, `v_cohort_retention` → **Transform Data**.

**Import hay DirectQuery?**

|  | Import | DirectQuery |
| :---- | :---- | :---- |
| Tốc độ tương tác | Rất nhanh (dữ liệu trong bộ nhớ) | Phụ thuộc Redshift, mỗi click là 1 query |
| Chi phí Redshift | Chỉ tốn khi refresh | Tốn mỗi lần người dùng tương tác |
| Độ tươi dữ liệu | Theo lịch refresh | Real-time |
| **Phù hợp project** | Dữ liệu cập nhật theo batch tháng | Không cần |

### 14.2. Power Query (Transform Data)

- Bỏ cột không dùng cho báo cáo (ví dụ `review_comment_title`, `review_comment_message` trong `fact_reviews`) → giảm dung lượng model.  
- Kiểm tra kiểu dữ liệu: `date` (Date), các cột tiền (Fixed decimal number), `*_ts` (Date/Time).  
- Đổi tên query cho thân thiện nếu muốn (ví dụ `dw fact_orders` → `fact_orders`).  
- **Close & Apply**.

### 14.3. Data model

Model view → tạo quan hệ (**1 → \***, *Single* cross-filter direction):

| Từ (1) | Đến (\*) |
| :---- | :---- |
| `dim_date[date_key]` | `fact_orders[purchase_date_key]`, `fact_order_items[purchase_date_key]`, `fact_payments[purchase_date_key]`, `fact_reviews[purchase_date_key]` |
| `dim_customer[customer_sk]` | `fact_orders[customer_sk]`, `fact_order_items[customer_sk]` |
| `dim_product[product_id]` | `fact_order_items[product_id]` |
| `dim_seller[seller_id]` | `fact_order_items[seller_id]` |

Thêm:

- `dim_date` → **Mark as date table** (cột `date`) → để các hàm time intelligence hoạt động.  
- Sort `dim_date[month_name]` by `month`; sort `day_name` by `day_of_week`.  
- `dim_customer[state]`, `dim_seller[state]` → Data category: **State or Province**; `lat`/`lng` → Latitude/Longitude.  
- **Ẩn** các cột khóa trên fact (`customer_sk`, `product_id`, `purchase_date_key`...) để người dùng kéo thả từ dim.  
- **Không** nối trực tiếp fact với fact – chúng "nói chuyện" với nhau qua dim chung (date, customer).

### 14.4. DAX measures

Tạo bảng rỗng `_Measures` (Enter data → tên `_Measures`) để chứa measure:

```DAX
Orders = COUNTROWS ( fact_orders )

Valid Orders =
CALCULATE ( [Orders], NOT fact_orders[order_status] IN { "canceled", "unavailable" } )

GMV =
CALCULATE (
    SUM ( fact_order_items[price] ),
    NOT fact_order_items[order_status] IN { "canceled", "unavailable" }
)

Freight =
CALCULATE (
    SUM ( fact_order_items[freight_value] ),
    NOT fact_order_items[order_status] IN { "canceled", "unavailable" }
)

Revenue = [GMV] + [Freight]

AOV = DIVIDE ( [Revenue], [Valid Orders] )

Customers = DISTINCTCOUNT ( fact_orders[customer_unique_id] )

Repeat Customer % =
VAR t =
    ADDCOLUMNS (
        VALUES ( fact_orders[customer_unique_id] ),
        "@n", CALCULATE ( COUNTROWS ( fact_orders ) )
    )
RETURN
    DIVIDE ( COUNTROWS ( FILTER ( t, [@n] >= 2 ) ), COUNTROWS ( t ) )

Delivered Orders = CALCULATE ( [Orders], fact_orders[is_delivered] = TRUE () )

On-time % =
DIVIDE (
    CALCULATE ( [Orders], fact_orders[is_delivered] = TRUE (), fact_orders[is_late] = FALSE () ),
    [Delivered Orders]
)

Avg Delivery Days =
CALCULATE ( AVERAGE ( fact_orders[delivery_days] ), fact_orders[is_delivered] = TRUE () )

Avg Review Score = AVERAGE ( fact_orders[review_score] )

% 1-2 Star =
DIVIDE (
    CALCULATE ( [Orders], fact_orders[review_score] <= 2 ),
    CALCULATE ( [Orders], NOT ISBLANK ( fact_orders[review_score] ) )
)

Cancel Rate % =
DIVIDE ( CALCULATE ( [Orders], fact_orders[order_status] IN { "canceled", "unavailable" } ), [Orders] )

Freight Ratio = DIVIDE ( [Freight], [Revenue] )

Late Item % =
DIVIDE (
    CALCULATE ( COUNTROWS ( fact_order_items ), fact_order_items[is_late] = TRUE () ),
    CALCULATE ( COUNTROWS ( fact_order_items ), NOT ISBLANK ( fact_order_items[is_late] ) )
)

Active Sellers = DISTINCTCOUNT ( fact_order_items[seller_id] )

GMV PY = CALCULATE ( [GMV], SAMEPERIODLASTYEAR ( dim_date[date] ) )

GMV YoY % = DIVIDE ( [GMV] - [GMV PY], [GMV PY] )

GMV PM = CALCULATE ( [GMV], DATEADD ( dim_date[date], -1, MONTH ) )

GMV MoM % = DIVIDE ( [GMV] - [GMV PM], [GMV PM] )

Retention % =
DIVIDE (
    SUM ( v_cohort_retention[customers] ),
    CALCULATE (
        SUM ( v_cohort_retention[customers] ),
        REMOVEFILTERS ( v_cohort_retention[month_n] ),
        v_cohort_retention[month_n] = 0
    )
)
```

&nbsp;

**Giải thích nhanh:**

- `DIVIDE` thay cho `/` để tránh lỗi chia cho 0\.  
- `Repeat Customer %` tính **trong ngữ cảnh filter hiện tại** (ví dụ trong năm 2019: khách mua ≥ 2 đơn trong năm 2019).  
- `GMV` lấy từ `fact_order_items` (grain item) còn `Orders` từ `fact_orders` (grain đơn) – mỗi measure lấy từ fact có **grain phù hợp** → không double counting.  
- `Retention %`: chia số khách của tháng thứ N cho số khách tháng 0 của cùng cohort.

### 14.5. Thiết kế 5 trang dashboard

| Trang | Visual gợi ý | Trả lời câu hỏi |
| :---- | :---- | :---- |
| **1\. Executive Overview** | KPI cards: GMV, Valid Orders, AOV, Customers, On-time %, Avg Review Score · Line: GMV theo tháng \+ GMV PY · Column: Orders theo `day_name` · Slicer: Year, Region | Tổng quan & tăng trưởng, hiệu ứng Black Friday |
| **2\. Sales & Category** | Bar: Top 15 `category_en` theo GMV · Matrix: category × year với GMV YoY % (conditional formatting) · Treemap: GMV theo region/state · Scatter: AOV vs Orders theo category | Category nào dẫn dắt doanh thu, tăng/giảm |
| **3\. Delivery & Logistics** | Filled map: On-time % theo state khách · Column: Avg Delivery Days theo region · Matrix: seller state × customer state với Late Item % · Line: On-time % theo tháng · Card: Freight Ratio | Giao hàng ở đâu tệ, tuyến nào hay trễ |
| **4\. Customer Experience & Seller** | Column: Avg Review Score theo `is_late` · Stacked bar: phân phối review\_score · Table: seller (GMV, Late Item %, Avg Review, items) có sort & filter tối thiểu số item · Line: Active Sellers theo tháng | Giao trễ ảnh hưởng review ra sao; seller nào cần hỗ trợ |
| **5\. Customer & Payment** | Matrix cohort: rows `cohort_month`, columns `month_n` (0–12), values `Retention %` (heatmap) · Card: Repeat Customer % · Donut: payment\_type theo value · Column: phân phối `payment_installments` | Khách có quay lại không; hành vi thanh toán |

**Nguyên tắc trình bày:** mỗi trang có 1 câu hỏi chính làm tiêu đề; KPI ở trên, xu hướng ở giữa, chi tiết ở dưới; dùng cùng bảng màu; tooltip giải thích định nghĩa KPI (mục 3.2).

### 14.6. Kiểm tra số liệu & refresh

- Card `Orders` theo từng tháng phải khớp file số liệu chuẩn (mục 12.3) và query Redshift (mục 13.6).  
- Sau khi pipeline nạp batch mới → **Home → Refresh** trong Power BI Desktop.

**Checkpoint Phase 8:** file `.pbix` 5 trang, số liệu khớp, mỗi trang có 2–3 insight ghi chú.

---

## 15\. Phase 9 – Orchestration với Glue Workflow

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

## 16\. Phase 10 – Vận hành, chi phí & dọn dẹp

### 16.1. Các yếu tố chi phí chính

| Dịch vụ | Tính tiền theo | Cách tiết kiệm |
| :---- | :---- | :---- |
| S3 | GB lưu trữ \+ request | Parquet nén tốt; xóa `tmp/`, `athena-results/` cũ (Lifecycle rule) |
| Glue ETL | DPU × thời gian chạy | Bắt đầu với 2 workers; đặt timeout; không bật job chạy định kỳ khi không cần |
| Glue Data Quality | Theo DPU khi chạy đánh giá | Chạy DQ at rest theo nhu cầu, không quá dày |
| Athena | TB dữ liệu scan | Lọc partition, chọn cột, data limit ở workgroup |
| Redshift Serverless | RPU-hours khi có query \+ storage | Base capacity thấp nhất, usage limit, dashboard dùng Import |

Tham khảo giá chính thức trên trang AWS Pricing của từng dịch vụ (khu vực `ap-southeast-1`) và kiểm tra các chương trình free tier/free trial đang áp dụng cho tài khoản.

### 16.2. Checklist dọn dẹp sau khóa học

- [ ] Xóa Redshift Serverless **workgroup** và **namespace** (có thể tạo snapshot trước nếu muốn giữ).  
- [ ] Xóa Glue workflow, triggers, jobs, crawlers, Data Quality rulesets (có schedule).  
- [ ] Xóa EventBridge rule, SNS topic.  
- [ ] Empty & delete S3 bucket.  
- [ ] Xóa Glue databases (`olist_raw`, `olist_silver`, `olist_gold`, `olist_quarantine`).  
- [ ] Xóa IAM roles tạo cho project.  
- [ ] Kiểm tra Billing sau 24h.

---

## 17\. Deliverables & tiêu chí nghiệm thu

### 17.1. Deliverables

| \# | Deliverable | Mô tả |
| :---- | :---- | :---- |
| 1 | Git repository | `generator/`, `glue_jobs/`, `sql/redshift/`, `sql/athena/`, `dq_rules/`, `powerbi/`, `docs/`, `README.md` |
| 2 | Architecture diagram | Sơ đồ kiến trúc \+ giải thích lựa chọn dịch vụ |
| 3 | Data Profiling Report | Bảng vấn đề dữ liệu (mục 8.4) \+ kết quả validate generator (mục 4.7) |
| 4 | Data Model document | Star schema, grain từng fact, SCD2, dist/sort key |
| 5 | DQ Report | Ruleset, kết quả theo batch, reconciliation, ví dụ quarantine |
| 6 | Power BI `.pbix` | 5 trang \+ insight |
| 7 | Demo 15 phút | Chạy 1 batch mới end-to-end → refresh dashboard thấy số liệu tháng mới |

### 17.2. Tiêu chí nghiệm thu (checklist kỹ thuật)

| Hạng mục | Tiêu chí đạt |
| :---- | :---- |
| Data Lake | Đúng layout & partition; raw immutable; Silver/Gold Parquet |
| ETL | Chạy lại 1 batch không thay đổi kết quả (chứng minh bằng số liệu trước/sau) |
| Data Quality | Có quarantine \+ lý do; reconciliation `diff = 0`; circuit breaker hoạt động |
| Modeling | Grain rõ ràng; SCD2 đúng (mỗi khách đúng 1 bản `is_current`); không double counting |
| Athena | Query phân tích chạy đúng; chứng minh partition pruning |
| Redshift | Load staging → dw trong transaction; số liệu khớp Athena |
| Power BI | Model sao, measure đúng định nghĩa KPI, số liệu khớp warehouse |
| Orchestration | 1 lệnh chạy cả pipeline; dừng & cảnh báo khi lỗi |
| Security & Cost | Least privilege, không mở `0.0.0.0/0`, có budget & usage limit, đã dọn dẹp |

---

## 18\. Lỗi thường gặp & cách xử lý

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
| :---- | :---- | :---- |
| Crawler tạo cột `col0, col1...` | Không nhận ra header | Dùng custom CSV classifier (mục 8.1), chạy lại crawler |
| `AccessDenied` khi Glue đọc/ghi S3 | Inline policy sai tên bucket | Kiểm tra ARN bucket và `bucket/*` trong policy |
| Bảng reviews lệch cột ở Athena raw | Comment có xuống dòng | Bình thường ở raw; phân tích từ Silver (Parquet) |
| Job DQ báo `ModuleNotFoundError: awsgluedq` | Glue version cũ | Dùng Glue 4.0 trở lên |
| Số dòng Silver gấp đôi sau khi chạy lại | Không purge partition trước khi ghi | Kiểm tra `purge_s3_path` đúng đường dẫn `ingest_date=D/` |
| Athena không thấy partition mới | Catalog chưa cập nhật | Với bảng tạo bằng `getSink(enableUpdateCatalog=True)` tự cập nhật; bảng khác dùng `MSCK REPAIR TABLE` hoặc chạy crawler |
| Join customer ↔ geolocation mất nhiều dòng | Zip mất số 0 đầu | `lpad(zip, 5, '0')` ở cả 2 phía |
| Số đơn tăng vọt sau khi join geolocation | Fan-out do nhiều toạ độ/zip | Aggregate geolocation về 1 dòng/zip trước khi join |
| COPY báo lỗi số cột / kiểu dữ liệu | DDL Redshift khác thứ tự/kiểu cột Parquet | So sánh schema bảng Gold trong Catalog với DDL; xem `sys_load_error_detail` |
| COPY báo không có quyền S3 | Chưa set IAM role default cho namespace | Namespace → Security and encryption → Manage IAM roles → *Set as default* |
| Data API: `permission denied for schema` | User `IAMR:OlistGlueRole` chưa được grant | Chạy các lệnh GRANT ở mục 13.5 |
| Power BI không kết nối được | Workgroup không public / SG chưa mở IP | Bật Publicly accessible, thêm inbound 5439 cho IP hiện tại (IP nhà mạng có thể đổi) |
| Time intelligence DAX trả blank | Chưa Mark as date table | Mark `dim_date` as date table |
| GMV trong Power BI lớn hơn Athena | Lấy SUM từ fact có grain không phù hợp hoặc thiếu filter status | Kiểm tra measure dùng `fact_order_items` và loại canceled/unavailable giống query Athena |

---

## 19\. Mở rộng (nâng cao)

| Chủ đề | Ý tưởng |
| :---- | :---- |
| **Apache Iceberg** | Chuyển Silver/Gold sang Iceberg trên Glue/Athena → dùng `MERGE INTO` thay cho pattern "latest \+ overwrite partition"; time travel |
| **Late-arriving data / CDC** | Sửa generator để gửi lại đơn khi đổi trạng thái và gửi review ở batch sau → kiểm chứng pipeline xử lý đúng |
| **Step Functions / MWAA** | Thay Glue Workflow bằng Step Functions (retry, branching) hoặc Airflow |
| **Lake Formation** | Phân quyền mức cột/dòng (ví dụ ẩn `customer_unique_id` với nhóm analyst) |
| **Redshift Spectrum** | Truy vấn trực tiếp `olist_gold` từ Redshift qua external schema thay vì COPY – so sánh trade-off |
| **Streaming** | Đẩy order events qua Kinesis Data Streams → Firehose → S3 Raw để mô phỏng near real-time |
| **CI/CD** | Deploy Glue job & SQL bằng CloudFormation/Terraform \+ GitHub Actions |
| **ML** | Dự đoán đơn có nguy cơ giao trễ hoặc review thấp từ `fact_orders` |

---

> **Tài liệu tham khảo:** Kaggle – Brazilian E-Commerce Public Dataset by Olist; AWS Documentation (Amazon S3, AWS Glue, AWS Glue Data Quality – DQDL reference, Amazon Athena, Amazon Redshift Serverless, Redshift Data API); Microsoft Learn – Power BI Amazon Redshift connector, DAX reference.