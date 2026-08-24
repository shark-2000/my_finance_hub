# My Finance Hub

A personal finance data engineering project built on **Databricks, PySpark, Delta Lake, and SQL**. The goal is to turn raw transaction data into reliable, analytics-ready datasets using a layered lakehouse architecture.

This repository is designed as a practical showcase of **data ingestion, transformation, dimensional thinking, financial analytics, and production-oriented PySpark patterns**.

## What this project demonstrates

- Incremental file ingestion with Databricks Auto Loader
- Bronze, Silver, and Gold data layers
- PySpark-based cleansing and enrichment
- Transaction classification into income, expense, transfer, essential, and discretionary spend
- Reusable transformation helpers instead of notebook-only logic
- Gold datasets for monthly, quarterly, yearly, category, merchant, trend, and financial-health analysis
- Analytics-ready outputs for BI dashboards and downstream applications

## Architecture

```mermaid
flowchart LR
    A[Transaction Sources] --> B[Raw Files / Volume]
    B --> C[Bronze\nAuto Loader]
    C --> D[Silver\nClean + Normalize + Categorize]
    D --> E[Gold\nBusiness Aggregations]
    E --> F[BI / Analytics]
    E --> G[API / Application Layer]

    subgraph Databricks Lakehouse
      C
      D
      E
    end
```

### Data flow

**Raw → Bronze → Silver → Gold → Analytics**

1. **Raw** stores source transaction files.
2. **Bronze** ingests files incrementally using Auto Loader.
3. **Silver** standardizes timestamps, amounts, transaction metadata, merchants/services, and spending categories.
4. **Gold** creates reusable business-level datasets for financial analysis.
5. **Consumption** can be handled through Power BI, Databricks SQL, APIs, or custom applications.

## Current implementation

### Bronze layer

The Bronze pipeline uses Databricks Auto Loader to ingest transaction CSV files from a Unity Catalog Volume and adds processing metadata.

```text
/Volumes/myfinancehub/raw/src/
        ↓
Databricks Auto Loader
        ↓
myfinancehub.bronze.transactions
```

### Silver layer

The Silver layer transforms raw transactions into a structured analytical dataset. It performs tasks such as:

- amount type normalization
- timestamp parsing
- transaction date/time derivation
- salary record normalization
- service/merchant extraction
- transaction categorization
- audit timestamp creation

### Gold layer

The Gold transformation code is intentionally separated into reusable PySpark functions so that business logic is easier to test, reuse, and maintain.

Current analytical outputs include:

| Dataset | Purpose |
|---|---|
| `transactions_enriched` | Analysis-ready transaction-level dataset |
| `monthly_finance` | Monthly income, expenses, savings, and ratios |
| `quarterly_finance` | Quarterly financial performance |
| `yearly_finance` | Year-level financial summary |
| `category_spending` | Spending by financial category |
| `merchant_spending` | Merchant/service-level spending analysis |
| `spending_trends` | Time-based spending patterns |
| `financial_health` | Financial health and savings indicators |

The transformation layer also distinguishes between:

- **Income**
- **Expense**
- **Transfer**
- **Essential spending**
- **Discretionary spending**

This prevents transfers between personal accounts from being incorrectly counted as expenses.

## Repository structure

```text
my_finance_hub/
├── README.md
└── my_finance_hub_etl/
    ├── raw_layer_gmail_ext.ipynb
    ├── silver_helper.py
    ├── gold_helper.py
    └── transformations/
        ├── bronze/
        │   └── ingestion.py
        ├── silver/
        │   └── transformation.py
        └── gold/
            ├── fact_transactions.py
            ├── monthly_finance.py
            ├── quarterly_finance.py
            ├── yearly_finance.py
            ├── category_spending.py
            ├── merchant_spending.py
            ├── spending_trends.py
            └── financial_health.py
```

## Tech stack

| Area | Technology |
|---|---|
| Data platform | Databricks |
| Processing | PySpark / Apache Spark |
| Storage format | Delta Lake |
| Ingestion | Databricks Auto Loader |
| Data organization | Bronze / Silver / Gold lakehouse layers |
| Governance/storage | Unity Catalog Volumes |
| Querying | SQL / Spark SQL |
| Source ingestion | Python / Gmail extraction / CSV |
| Consumption | BI dashboards, SQL analytics, APIs |

## Example business metrics

The Gold layer is designed to support metrics such as:

- Total income
- Total expenses
- Net savings
- Savings rate
- Expense-to-income ratio
- Essential vs discretionary spending
- Spending by category
- Spending by merchant/service
- Monthly and quarterly trends
- Transaction frequency

## Engineering decisions

### Reusable transformations

Core Silver and Gold business logic is kept in helper modules rather than embedded entirely in notebooks. This makes the code easier to test and reuse across pipelines.

### Transfer-aware financial calculations

Transfers between owned accounts are separated from true expenses. This avoids overstating spend and produces more meaningful savings and expense metrics.

### Incremental ingestion

The Bronze layer uses Auto Loader rather than repeatedly scanning and reprocessing the full source dataset.

### Analytics-ready Gold models

The Gold layer converts transaction-level records into datasets optimized for reporting and downstream analysis instead of forcing BI tools to repeatedly perform complex transformations.

## Running the project

The project currently targets a Databricks workspace.

### Prerequisites

- Databricks workspace
- Unity Catalog enabled
- Access to create/read catalog, schema, tables, and volumes
- Databricks Runtime with PySpark support
- Source transaction files available in the configured raw Volume

### Expected namespace

The code currently uses the `myfinancehub` catalog with Raw/Bronze/Silver/Gold-style schemas. Review the constants and table paths in the source files before running the pipeline in another workspace.

### Suggested execution order

```text
1. Raw extraction
2. Bronze ingestion
3. Silver transformation
4. Gold transformations
5. BI / analytics consumption
```

## Portfolio focus

This project is intentionally being developed beyond a dashboard demo. It is meant to demonstrate the complete path from raw operational data to trusted analytical outputs:

```text
Source → Ingestion → Validation → Transformation → Business Model → Analytics
```

That makes it useful as a reference implementation for small analytics automation, ETL, lakehouse, and BI modernization projects.

## Roadmap

- [ ] Add automated data-quality checks
- [ ] Add unit tests for transformation functions
- [ ] Add CI/CD workflow
- [ ] Add Databricks Asset Bundle configuration
- [ ] Add orchestration and dependency management
- [ ] Add schema documentation / data dictionary
- [ ] Add sample or synthetic input data for reproducibility
- [ ] Add Power BI dashboard screenshots
- [ ] Add Microsoft Fabric implementation of the same logical pipeline
- [ ] Add API layer for application consumption
- [ ] Add architecture and data-model diagrams
- [ ] Add monitoring and pipeline observability

## Security

Credentials should never be committed to the repository. Use Databricks secret management or environment-specific secret stores for external-service credentials.

The repository should contain only code, configuration templates, documentation, and sanitized/sample data.

## Why I built this

The project explores how modern data engineering can improve personal-finance analytics by replacing manual data preparation with a repeatable pipeline and a governed analytical model.

It also serves as a platform-neutral learning foundation: the same ingestion, transformation, modeling, quality, and orchestration concepts can be implemented on **Databricks or Microsoft Fabric**.

## Author

**Katyayan Sharma**  
Data Engineering • BI & Analytics • Python • SQL • PySpark • Databricks • Power BI
