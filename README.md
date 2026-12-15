# FMCG Incremental Databricks Pipeline

This project builds a **Sports Bar / FMCG** data model in Databricks from CSV files stored on S3. It standardizes source data, creates bronze/silver/gold Delta tables, and merges child-company dimensions and monthly sales facts into the parent-company model.

The initial load is followed by an incremental process for new order files. Repeated arrivals recalculate the affected monthly aggregates rather than simply adding another increment.

---

## 1. Purpose and scope

The pipeline supports three sources of dimension data and one source of order/fact data:

- **Customers** — customer identity, location, market/platform/channel attributes.
- **Products** — product identity, division, category, variant, and deterministic product code.
- **Gross price** — monthly product prices, reduced to the latest preferred price per product and year.
- **Orders** — daily order quantities, converted to monthly sales quantities.

The main outputs are child-company tables with the `sb_` prefix and the corresponding parent-company tables without that prefix.

### Architecture

```
S3 CSV files
    │
    ├── Notebook-specific bronze ingestion and cleansing
    │       ├── Raw rows + read timestamp + source file metadata
    │       └── Delta tables, generally with Change Data Feed enabled
    │
    ├── Silver standardization / joins
    │       ├── Deduplication and business-rule corrections
    │       ├── Product-code enrichment
    │       └── Delta upserts or overwrites, depending on notebook
    │
    └── Gold child models
            ├── Monthly grain (facts) or curated dimensional columns
            └── Delta MERGE into parent-company gold tables
```

The **parent-company tables are pre-existing targets**, not tables created by this project. The setup notebook creates only the `FMCG` catalog and its bronze/silver/gold schemas.

---

## 2. Repository layout

```text
FMCG-Incremental-Databricks-Pipeline/
├── 1_setup/
│   ├── setup(catalog)                 # Create FMCG catalog and bronze/silver/gold schemas
│   ├── dim_date_table_creation        # Create monthly gold date dimension
│   └── utilities                      # Shared bronze/silver/gold schema names
├── 2_Dimension_Data_Processing/
│   ├── 1_Customer_Data_Processing
│   ├── 2_products_data_processing
│   └── 3_pricing_data_processing
├── 3_Fact_Data_Processing/
│   ├── 1_full_load_fact
│   └── 2_incremental_load_fact
├── Databricks_Incremental_Pipeline/   # Currently an empty folder
└── .github/workflows/blank.yml         # Empty workflow placeholder
```

### Source files

- Dimensions: `s3://sportsbar-dp-storage/{data_source}/*.csv`
- Orders: `s3://sportsbar-dp-storage/orders/landing/*.csv`
- Processed orders: `s3://sportsbar-dp-storage/orders/processed/`

Each dimension notebook uses its own widget-defined `data_source`. The default values are `customers`, `products`, `gross_price`, and `orders` respectively.

### Widgets and configuration

| Notebook | Widgets | Defaults |
| --- | --- | --- |
| All processing notebooks | `catalog` | `fmcg` |
| Customer | `Data_source` | `customers` |
| Products | `data_source` | `products` |
| Pricing | `data_source` | `gross_price` |
| Fact (both) | `data_source` | `orders` |

`utilities` defines only the schema constants: `bronze_schema = "bronze"`, `silver_schema = "silver"`, and `gold_schema = "gold"`. It is imported through `%run` in each downstream notebook.

### Storage naming

| Source | Bronze | Silver | Child gold | Parent gold target |
| --- | --- | --- | --- | --- |
| Customers | `fmcg.bronze.customers` | `fmcg.silver.customers` | `fmcg.gold.sb_dim_customers` | `fmcg.gold.dim_customers` |
| Products | `fmcg.bronze.products` | `fmcg.silver.products` | `fmcg.gold.sb_dim_products` | `fmcg.gold.dim_products` |
| Gross price | `fmcg.bronze.gross_price` | `fmcg.silver.gross_price` | `fmcg.gold.sb_dim_gross_price` | `fmcg.gold.dim_gross_price` |
| Orders | `fmcg.bronze.orders`; staging during incremental loads | `fmcg.silver.orders`; staging during incremental loads | `fmcg.gold.sb_fact_orders` | `fmcg.gold.fact_orders` |

The order table names are dynamically derived from the `catalog` and `data_source` widgets. Several dimension references are hard-coded to `fmcg`, so changing only the widget will not fully relocate the pipeline.

---

## 3. Running the pipeline

### Recommended order

1. **One-time setup:** run `1_setup/setup(catalog)` to create the catalog and schemas.
2. **One-time date dimension:** run `1_setup/dim_date_table_creation` if `fmcg.gold.dim_date` is required.
3. **Products:** run `2_products_data_processing`. Products must exist before pricing and fact processing because they join to `fmcg.silver.products` for `product_code`.
4. **Customers:** run `1_Customer_Data_Processing`.
5. **Pricing:** run `3_pricing_data_processing`. It depends on products.
6. **Initial fact load:** run `3_Fact_Data_Processing/1_full_load_fact` for the first set of order files.
7. **Subsequent order arrivals:** run `3_Fact_Data_Processing/2_incremental_load_fact` after placing new CSVs only in the orders landing directory.

Dimension notebooks overwrite their bronze/silver/child-gold tables and then upsert the parent target. Fact bronze loads are append-based; silver and gold tables use upsert logic when they already exist.

### Date dimension

`dim_date_table_creation` generates one row per month from **2024-01-01 through 2025-12-01** and overwrites `fmcg.gold.dim_date`. Columns include `month_start_date`, integer `date_key` (`yyyyMM`), `year`, month names, `quarter`, and `year_quarter`.

If orders extend beyond December 2025, this notebook must be updated before relying on the date dimension for those periods.

---

## 4. Processing details

### 4.1 Customers

`1_setup/utilities` is loaded first. The notebook reads `customers.csv` with a header and inferred schema, then adds `read_timestmp`, file name, and file size metadata.

**Silver transformations**
- Deduplicate by `customer_id`.
- Trim customer names and standardize capitalization with `initcap`.
- Map spelling variants to three canonical cities: **Bengaluru, Hyderabad, New Delhi**. Values that remain outside this list become null.
- Apply four business-approved city corrections by `customer_id`:
  - `789403` → New Delhi
  - `789420` → Bengaluru
  - `789521` → Hyderabad
  - `789603` → Hyderabad
- Cast `customer_id` to string.
- Add `customer` as `customer_name-city`, defaulting to `Unknown` only when city is null; `market = India`, `platform = Sports Bar`, and `channel = Acquisition`.

**Outputs**
- Silver includes all processing columns.
- Child gold selects `customer_id`, `customer_name`, `city`, `customer`, `market`, `platform`, and `channel`, then overwrites `fmcg.gold.sb_dim_customers`.
- Parent merge uses `customer_id` renamed to `customer_code`; matched rows are updated and unmatched rows inserted.

### 4.2 Products

The notebook reads `products.csv`, infers its schema, adds ingestion metadata, and overwrites `fmcg.bronze.products` with Change Data Feed enabled.

**Silver transformations**
- Deduplicate by `product_id`.
- Standardize category capitalization.
- Correct `Protien` to `Protein` in product names and categories.
- Map categories to parent divisions (`Nutrition Bars`, `Breakfast Foods`, `Dairy & Recovery`, `Healthy Snacks`, `Hydration & Electrolytes`, or `Other`).
- Extract the size text in parentheses into `variant`.
- Generate a deterministic 256-bit SHA-2 `product_code` from the product name.
- Replace nonnumeric `product_id` values with `999999` and cast IDs to string.
- Rename `product_name` to `product` and select the standardized product columns.

The silver and child-gold tables are overwritten. The parent gold table is upserted on `product_code`.

### 4.3 Gross price

The notebook reads `gross_price.csv` and writes bronze with Change Data Feed enabled. Silver processing:

- Parses mixed month formats (`yyyy/MM/dd`, `dd/MM/yyyy`, `yyyy-MM-dd`, and `dd-MM-yyyy`) into dates.
- Converts valid numeric prices to `double`; negative values are made positive and nonnumeric values such as `unknown` become `0`.
- Inner-joins products on `product_id` to add `product_code`, dropping rows without a product match.
- Overwrites `fmcg.silver.gross_price`.

Child gold retains `product_code`, `month`, and `gross_price`. Parent processing partitions by `product_code` and year, prefers **nonzero** prices and the most recent month, selects one row per product/year, renames the value to `price_inr`, casts year to string, and merges into `fmcg.gold.dim_gross_price` on `product_code`.

### 4.4 Orders — full load

`1_full_load_fact` reads every CSV in the orders landing path, appends it to `fmcg.bronze.orders`, and then moves those files to `processed/`. The processed files are not consumed again by the full-load notebook.

**Silver and child gold**
- Remove rows with null `order_qty`.
- Replace nonnumeric `customer_id` values with `999999` and cast to string.
- Remove weekday prefixes and parse four date formats.
- Deduplicate on order/date/customer/product/quantity, cast `product_id` to string, and inner-join products to add `product_code`.
- Upsert `fmcg.silver.orders` using order date, order ID, product code, and customer ID.
- Project `order_id`, `date`, `customer_code`, `product_code`, `product_id`, and `sold_quantity`, then upsert `fmcg.gold.sb_fact_orders` using date, order ID, product code, and customer code.

**Monthly parent merge**
- Truncate each order date to its month start.
- Sum `sold_quantity` by month, product, and customer.
- Merge into `fmcg.gold.fact_orders` using date, product code, and customer code.

### 4.5 Orders — incremental load

The incremental notebook uses the same widget/table pattern but isolates each arrival in `fmcg.bronze.staging_orders`. It also creates `fmcg.silver.staging_orders` after silver processing.

1. List landing CSV files. If none exist, print a skip message and call `dbutils.notebook.exit("SKIPPED: no files on landing path")`; downstream cells are skipped and the run exits successfully.
2. Read the landing CSVs, append them to bronze, and write them to the bronze staging table.
3. Move all landing files to `processed/`.
4. Clean and standardize only the staged incremental data.
5. Upsert the main silver orders table and overwrite the silver staging table.
6. Upsert the child gold fact with the staged rows.
7. Identify all month starts present in the staged data.
8. Read the child gold rows only for those affected months.
9. Recalculate monthly quantities across the complete child-gold slice for those months, rather than adding only the increment.
10. Merge recalculated monthly rows into the parent fact.
11. Drop both bronze and silver staging tables.

This affected-month recalculation avoids double counting when the same monthly customer/product aggregates receive additional daily rows.

---

## 5. Data-quality and operational notes

- **Invalid IDs:** nonnumeric customer and product IDs become `999999`. This preserves rows but represents a shared fallback entity; review it when interpreting sales.
- **Inner joins:** orders and prices without a product match are removed. Product completeness therefore directly affects fact volume.
- **Price policy:** nonnumeric and missing-price text becomes zero, and negative numeric prices become positive. The parent table prefers the latest nonzero price per product/year.
- **Idempotency:** Delta merge keys prevent duplicate business rows on repeated runs, but dimension bronze/silver/child-gold overwrites are full refreshes. Re-running an order load without new landing files appends nothing; incremental processing skips cleanly.
- **File movement:** order files move only after ingestion into bronze. Do not place files directly in `processed/`; the pipeline expects them to arrive in `landing/`.
- **Catalog dependency:** several downstream references are hard-coded to `fmcg`, including parent tables and product joins. The `catalog` widget alone does not make every component portable.
- **Change Data Feed:** most tables are written with `delta.enableChangeDataFeed=true`; this is table configuration, not the mechanism used by the incremental load.

---

## 6. Repository maintenance notes

- `Databricks_Incremental_Pipeline/` and `.github/workflows/blank.yml` are placeholders and contain no pipeline logic.
- There is no automated test suite in this repository; validation is notebook-based.
- The separate `Consolidated_Pipeline` folder in the user workspace contains related notebooks, but this README documents the current project folder only.

---

## 7. Quick validation checklist

- `fmcg.bronze.products` and `fmcg.silver.products` are populated and standardized.
- Product, customer, and price child gold tables exist with the expected columns.
- `fmcg.gold.fact_orders` has one row per month/product/customer at the merged grain.
- Reapplying the same incremental file produces the same parent totals rather than duplicating quantity.
- An empty landing directory makes the incremental notebook finish with a skip message, not an error.
- Successful order processing leaves no consumed CSVs in `landing/`; they are moved to `processed/`.
- Both bronze and silver order staging tables are dropped after a successful incremental run.

The Data Flow Architecture

<img width="20005" height="11129" alt="project_architecture" src="https://github.com/user-attachments/assets/da02d3de-7d4c-4fcc-8568-190d2fea3514" />


<img width="1236" height="751" alt="Screenshot 2026-12-13 at 1 23 58 PM" src="https://github.com/user-attachments/assets/33f9c877-7c5b-48a5-829d-8f2deb3325b4" />

the job run status on data bricks 

<img width="1436" height="786" alt="Screenshot 2026-12-13 at 1 27 57 PM" src="https://github.com/user-attachments/assets/80f627fa-d545-4268-a0a4-e5da2511356d" />

S3 bucket in AWS enviroment

<img width="1437" height="751" alt="Screenshot 2026-12-13 at 1 36 04 PM" src="https://github.com/user-attachments/assets/b1d486cf-13c8-4329-bb5a-60f4f4364484" />

Dashboard

<img width="6000" height="6364" alt="FMCG Dashboard 2026-12-15 14_07_pages-to-jpg-0001" src="https://github.com/user-attachments/assets/1e6925a4-4b0d-4fa6-84ab-beb31873051b" />


