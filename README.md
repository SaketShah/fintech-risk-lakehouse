# US Banking & FinTech Risk Lakehouse

A Databricks Lakehouse pipeline and risk investigation built on live US federal APIs. It combines consumer complaint data, quarterly bank financials, and Treasury interest rates to separate true institution-level operational risk from bank-size bias and macroeconomic trends.

## Business Problem

Risk teams that rank banks by raw complaint volume face three blind spots:

1. **Size bias.** Mega-banks top raw complaint lists simply because they hold trillions in deposits, hiding higher complaint intensity at smaller or card-heavy banks.
2. **Unlinked and changing records.** Consumer complaints list parent holding companies or non-bank payment apps, while FDIC records track chartered operating banks. Complaint statuses also update days after initial submission.
3. **Missing macro context.** Without interest-rate data, teams cannot distinguish industry-wide financial stress from bank-specific operational failures.

## Data Sources (Live, Public, No Auth Required)

| Source | Endpoint / Scope | Role in Pipeline |
| :--- | :--- | :--- |
| **CFPB Consumer Complaints API** | 12 months of 2026 complaints across Credit Cards, Checking/Savings, and Money Transfers (`226,764` verified records) | Event-level consumer risk signal |
| **FDIC BankFind Suite API** | Active US banks and 4 quarters of Call Report financials (`2025 Q4 – 2026 Q3`) | Point-in-time bank deposits (`$B`), assets, and profitability |
| **US Treasury Fiscal Data API** | 36 months of monthly average interest rates (`Treasury Bills`) | Macroeconomic rate context |

## Architecture (Databricks Medallion on Unity Catalog)

```text
Live Public APIs (CFPB, FDIC, US Treasury)
  └─> Unity Catalog Volume (/Volumes/fintech_risk/raw/landing, Hive-partitioned JSON)
        └─> Bronze (Raw Delta tables + _ingested_at, _source_api, _batch_date + column comments)
              └─> Silver (Delta MERGE upserts, 2-pass Entity Resolution, FDIC SCD Type 2)
                    └─> Gold (Point-in-time Star Schema + 3 Risk & Macro Marts)
                          └─> Root-Cause Investigation + Databricks AI/BI Dashboard + Executive Memo
```

### Engineering Highlights

* **Completeness over silent truncation.** Initial profiling caught a `5,000`-row API cap per monthly query. Extraction was redesigned into weekly date windows with `frm` pagination under Elasticsearch's `10,000`-row limit and `assert len(records) == true_total` checks.
* **Idempotent upserts.** `silver.cfpb_complaints` deduplicates incoming rows with `ROW_NUMBER()` and applies Delta `MERGE` on `complaint_id`, updating late bank responses without creating duplicates.
* **Two-pass entity resolution.** `silver.company_fdic_map` normalizes company names via regex (`56.5%` match) and applies a 5-bank holding-company crosswalk (`~65%` FDIC bank match). Unmatched firms are classified as `NON_BANK_FINTECH`, `CREDIT_UNION`, `CREDIT_BUREAU`, or `OTHER_NON_BANK` so payment apps are never dropped.
* **SCD Type 2 point-in-time joins.** `silver.fdic_institutions_scd2` tracks quarterly deposit and asset shifts with non-overlapping effective date ranges (`effective_start_date`, `effective_end_date`, `is_current`). Joining complaints to point-in-time bank profiles produced zero fan-out (`silver_rows == gold_rows`).

## Key Findings (Live 2026 Data)

* **Deposit normalization reverses raw bank rankings.** Among FDIC banks with at least `$10B` in deposits, Bank of America fell 11 places (`#3` raw volume to `#14` per `$1B` deposits). Synchrony Bank (`#1`), Barclays Bank Delaware (`#2`), SoFi Bank (`#3`, `+8` ranks), USAA (`#5`, `+9` ranks), First National Bank of Omaha (`+17` ranks), and Optum Bank (`+18` ranks) rose to the top. Card-heavy issuers naturally carry higher complaint intensity relative to deposits and should be benchmarked against card-centric peers.
* **Non-bank FinTechs drove 9 of the top 10 complaint spikes.** Pairing statistical significance (`3-month rolling Z-score >= 2.0`) with materiality (`MoM >= 35%`, minimum `50` complaints) isolated 10 major shocks. Nine occurred at non-bank payment and FinTech platforms, led by a `+633%` May 2026 credit-card spike at Imprint Payments (driven by account-closure failures, replacement card issues, and customer service) and repeat money-transfer spikes at TClub in August and November.
* **Three non-bank platforms represent 17% of volume.** Block (Cash App), PayPal (Venmo), and Chime generated `38,609` complaints in 2026 despite holding no FDIC bank charter.
* **Macro co-movement, not proven causation.** Across the 11 full months of 2026 (`n = 11`), monthly complaint volume correlated with Treasury Bill rates (`r = +0.841` Money Transfers, `+0.823` Credit Cards, `+0.753` Checking/Savings). Because 11 months is a short window with a shared Q3–Q4 upward trend, this is documented as directional co-movement pending a 24–36 month seasonally adjusted check.

## How to Run

1. **Databricks Free Edition setup:** Create the `fintech_risk` catalog, schemas (`raw`, `bronze`, `silver`, `gold`), and Volume (`fintech_risk.raw.landing`) as shown in `docs/milestones.md`.
2. **Run notebooks in order (`01` through `04`)** on Serverless compute. No API keys are required.
3. **Review outputs:** Inspect the Gold marts (`mart_institution_risk_scorecard`, `mart_product_spike_monitor`, `mart_macro_complaint_correlation`), the published Databricks AI/BI Dashboard, and `deliverables/executive_risk_memo.md`.
