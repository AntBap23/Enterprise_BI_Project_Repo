# Enterprise Operations Intelligence Platform

An analytics engineering project that turns retail operational CSVs into PostgreSQL tables and dbt models for business reporting. It demonstrates the work between raw data and a useful dashboard: cleaning identifiers, checking relationships, defining table grain, and organizing reusable dimensions and facts.

## Business purpose

Customer, product, store, region, and order data must agree before revenue and performance reporting can be trusted. This project builds a layered workflow for preparing those datasets and making reporting logic easier to inspect.

```text
Raw CSVs → Python cleaning → validation → PostgreSQL raw schema
         → dbt staging → dimensions and order facts → BI extracts
```

## Engineering highlights

- Separate cleaning modules for customers, products, stores, regions, and orders.
- Referential filtering of order records against cleaned product and store identifiers.
- Configurable PostgreSQL loading with chunked CSV processing.
- dbt staging views and mart tables with model YAML definitions.
- Customer, date, product, region, and store dimensions alongside order facts.
- SQL extracts and dashboard assets for downstream reporting.

## Explore the implementation

| Area | Entry point |
| --- | --- |
| Cleaning and validation orchestration | [python/pipeline.py](python/pipeline.py) |
| Dataset cleaning rules | [python/run_cleaning.py](python/run_cleaning.py) |
| Data quality checks | [python/validation.py](python/validation.py) |
| PostgreSQL loading | [python/load_to_db.py](python/load_to_db.py) |
| Source and staging definitions | [models/](models/) |
| BI extraction SQL | [dashboard_data/](dashboard_data/) |

## Local workflow

Use Python, PostgreSQL, and a dbt PostgreSQL profile.

```bash
git clone https://github.com/AntBap23/Enterprise_BI_Project_Repo.git
cd Enterprise_BI_Project_Repo
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

The cleaner expects `data/raw/raw_customers.csv`, `raw_products.csv`, `raw_stores.csv`, `raw_regions.csv`, and `raw_orders.csv`. Configure a local `DATABASE_URL` for the loader; optional settings include `DATA_DIR`, `RAW_SCHEMA`, `IF_EXISTS`, and `CHUNKSIZE`.

```bash
python python/pipeline.py
```

The loader defaults to replacing destination tables. Use a dedicated development database and review the loading mode before executing it.

Create a dbt profile named `enterprise_bi_project` outside the repository, with access to the selected database and schemas. Then:

```bash
dbt debug
dbt run
dbt test
```

## Scope and next steps

This is a portfolio implementation of an analytics engineering workflow. A successful local dbt run depends on matching source schema and table names to the loaded data. The repository includes overlapping order fact model definitions that should be reconciled before treating the marts as a single reporting contract.

Automated scheduling, a packaged deployment environment, and a complete KPI dictionary remain useful next steps. The README does not claim measured production performance or business savings.

## Author

[Anthony Baptiste](https://github.com/AntBap23) · [Portfolio](https://anthony-baptiste.com)
