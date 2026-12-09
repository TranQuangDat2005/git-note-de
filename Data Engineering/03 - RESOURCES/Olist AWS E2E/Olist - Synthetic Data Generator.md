---
tags: [de, olist, reference]
project: Olist AWS E2E
source_section: 4
---

# 4. Làm giàu dataset (Synthetic Data Generator)

[[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Requirements và KPI|Mục trước]] · [[01 - PROJECTS/Olist AWS E2E/Olist AWS E2E|Tổng quan Olist]] · [[01 - PROJECTS/Olist AWS E2E/01 - Planning/Olist - Kiến trúc AWS|Mục sau]]

> Nguồn: [[03 - RESOURCES/Olist AWS E2E/Olist E2E Data Engineering AWS Project|tài liệu đầy đủ]] · Mục 4.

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

Generator chạy **từng tháng một** nên bộ nhớ chỉ phụ thuộc số đơn/tháng, không phụ thuộc tổng số tháng. Cuối mỗi tháng script in số lượng bản ghi và số lỗi đã bơm (lưu lại log này để đối chiếu với kết quả Data Quality ở [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 03 - Raw to Silver và DQ|Phase 3]]).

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

- Mỗi đơn chỉ xuất hiện **1 lần** ở batch tháng mua (snapshot cuối tháng). Hệ thống thật sẽ gửi lại đơn khi đổi trạng thái (CDC) – pipeline của chúng ta **vẫn được thiết kế để xử lý** trường hợp này (dedup theo `ingest_date` mới nhất, xem [[01 - PROJECTS/Olist AWS E2E/02 - Phases/Olist - Phase 04 - Silver to Gold và Modeling|Phase 4]]).  
- Review được gửi cùng batch với đơn (đơn giản hóa; thực tế review có thể đến muộn – *late-arriving data*).  
- Comment review được lấy lại từ pool comment gốc – phù hợp mục đích đào tạo, không dùng cho mục đích thương mại (license CC BY-NC-SA).

---
