# Enterprise Medicare Part D Analytics & Security Pipeline (26.7M Rows)

An end-to-end, enterprise-grade ELT (Extract, Load, Transform) data pipeline designed to ingest, cleanse, model, audit, and secure **26,794,878 rows** of raw public healthcare data from the Centers for Medicare & Medicaid Services (CMS). 

**Data Source:** [CMS Medicare Part D Prescriber Summary](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug)

This pipeline represents a highly optimized, HIPAA-compliant Star Schema built in Snowflake, sourced from Google Cloud Storage (GCS). Beyond standard SQL transformations, it features a specialized **Python Research Layer** utilizing **Pandas and NumPy** for outlier detection and feature engineering—preparing datasets specifically for AI/ML research environments.

---

## 1. Cloud Architecture & Data Flow

The architecture operates under a strict separation of concerns, transitioning raw data securely across schemas while isolating compute and storage resources.

```
[ GCS Bucket ]
      │ (Secure Storage Integration / IAM-based trust)
      ▼
[ Snowflake Stage (External Stage) ]
      │
      ▼  (Stage 1: Raw Ingestion via COPY INTO)
[ cms_dw.raw.raw_partd_prescribers ] (All VARCHAR landing)
      │
      ▼  (Stage 2: Staging Layer with TRY_CAST data cleansing)
 ┌────┴────────────────────────┐
 ▼                             ▼
[ stg_prescribers ]      [ stg_drug_claims ]
 └────┬────────────────────────┬┘
      │                        │
      ▼                        ▼ (Stage 3: SCD Type 2 Merge Pipeline)
 ┌────────────────────────────────────────────────────────┐
 ▼                                                        ▼
[ dim_provider ]  ◀─────── [ fct_claims ] ───────▶  [ dim_drug ]
 (SCD Type 2)              (Clustered Table)
      │                            │
      ▼ (Dynamic Masking)          ▼
[ Secure Reporting Views ] ◀───────┘
      │
      ├─► [ v_dq_pipeline_scorecard ] (Continuous Data Quality Audit)
      └─► [ Python Enrichment Layer ] ──► [ FACT_CLAIMS_ENRICHED ] (Gold Layer)
```

---

## 2. Advanced Enterprise Implementations

### A. Data Quality & Reconciliation (Keeping Our Data Clean)
If you put bad data in, you get bad decisions out—especially in healthcare, where a single missing ID or incorrect calculation can break compliance. This pipeline features an automated safety net: after every load, the system runs diagnostic assertions (NPI null-rates, negative cost detection, and raw-to-staging volume audits) and logs them to a live pipeline scorecard.

### B. HIPAA Compliance & Dynamic Data Masking (PHI Protection)
Doctor and patient names are protected under HIPAA laws. I implemented **Dynamic Data Masking** in Snowflake using Role-Based Access Control (RBAC). The data on disk stays secure, but Snowflake dynamically redacts content to `***[REDACTED PHI]***` for restricted roles in real-time, without altering physical storage.

### C. Slowly Changing Dimensions (SCD) Type 2 (History Tracking)
Doctors move states and change specialties. To preserve historical accuracy for longitudinal studies, I designed an **SCD Type 2** pipeline. It uses an ACID-compliant transaction block to "close out" old records and insert new active ones, ensuring that a claim in 2025 is associated with the doctor's specialty at that exact time.

### D. AI Research Readiness & Feature Engineering (Pandas & NumPy)
To support AI research, a "Gold Layer" was built using Python. This layer goes beyond cleaning by mathematically preparing data for model training:
* **Outlier Handling:** Uses `np.percentile` and `np.clip` to handle "long-tail" skew and data entry errors.
* **Vectorized Math:** Calculates **Z-scores** and **Log-transformations** using NumPy for maximum computational efficiency.
* **Validation Gate:** Includes a Pandas-driven validation block to ensure data integrity before researchers ingest it into ML models.

---

## 3. Step-by-Step Implementation Playbook

### Stage 1: Infrastructure & Raw Ingestion

```sql
-- 1.1 Secure Storage Integration (Cross-Cloud Trust)
USE ROLE ACCOUNTADMIN;
CREATE OR REPLACE STORAGE INTEGRATION gcs_cms_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'GCS'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('gcs://cms-partd-data-demo/');

-- 1.4 Create External Stage Pointer
CREATE OR REPLACE STAGE cms_dw.raw.gcs_cms_stage
  URL = 'gcs://cms-partd-data-demo/'
  STORAGE_INTEGRATION = gcs_cms_integration
  FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- 1.6 Execute Ingestion (26.7M Rows)
COPY INTO cms_dw.raw.raw_partd_prescribers
FROM @cms_dw.raw.gcs_cms_stage
ON_ERROR = 'CONTINUE';
```

### Stage 2: Staging & Cleanse (Handling Suppression Flags)

```sql
-- Converting suppressed asterisk data '*' safely to NULL using TRY_CAST
CREATE OR REPLACE TABLE cms_dw.staging.stg_drug_claims AS
SELECT
  CAST(Prscrbr_NPI AS INT) AS npi,
  UPPER(NULLIF(TRIM(Brnd_Name), '')) AS drug_name,
  COALESCE(TRY_CAST(NULLIF(TRIM(Tot_Benes), '') AS INT), 0) AS beneficiary_count,
  COALESCE(TRY_CAST(NULLIF(TRIM(Tot_Drug_Cst), '') AS DOUBLE), 0.0) AS total_drug_cost
FROM cms_dw.raw.raw_partd_prescribers
WHERE Prscrbr_NPI IS NOT NULL;
```

### Stage 7: SCD Type 2 Transaction Pipeline

```sql
BEGIN TRANSACTION;
  -- A. Expire outdated records
  UPDATE cms_dw.analytics.dim_provider target
  SET target.expiry_date = CURRENT_DATE() - 1, target.is_current = FALSE
  FROM cms_dw.staging.stg_prescribers source
  WHERE target.npi = source.npi AND target.is_current = TRUE
    AND (target.specialty <> source.specialty OR target.state <> source.state);

  -- B. Insert new active records
  INSERT INTO cms_dw.analytics.dim_provider (npi, provider_name, specialty, state, is_current)
  SELECT source.npi, CONCAT_WS(', ', source.last_name, source.first_name), source.specialty, source.state, TRUE
  FROM cms_dw.staging.stg_prescribers source
  LEFT JOIN cms_dw.analytics.dim_provider target ON source.npi = target.npi AND target.is_current = TRUE
  WHERE target.npi IS NULL;
COMMIT;
```

### Stage 9: AI Research Enrichment (Pandas & NumPy)

```python
import pandas as pd
import numpy as np
from snowflake.connector.pandas_tools import write_pandas

def enrich_for_research(df):
    # Handle edge cases: Clip costs to 0 and 99th percentile to reduce noise
    p99 = np.percentile(df['TOTAL_DRUG_COST'], 99)
    df['CLIPPED_COST'] = np.clip(df['TOTAL_DRUG_COST'], a_min=0, a_max=p99)

    # NumPy Vectorized Z-Score calculation
    mean, std = np.mean(df['CLIPPED_COST']), np.std(df['CLIPPED_COST'])
    df['COST_Z_SCORE'] = (df['CLIPPED_COST'] - mean) / std

    # Log Transformation for ML readiness
    df['LOG_COST'] = np.log1p(df['CLIPPED_COST'])
    return df

# Automated high-throughput ingestion into the GOLD layer
write_pandas(conn, df_gold, table_name='FACT_CLAIMS_ENRICHED', schema='ANALYTICS', overwrite=True)
```

---

## 4. Key Takeaways 

* **Handling Suppression:** Used `TRY_CAST` + `COALESCE` to handle the real-world CMS privacy suppression (`*`) that otherwise crashes numeric pipelines.
* **Architecture:** Deployed a "Split-Table" SCD Type 2 pattern to preserve history without slowing down daily lookup queries.
* **Security:** Enforced HIPAA compliance via Dynamic Masking, ensuring PHI is only accessible to authorized roles (e.g., `DATA_ENGINEER`).
* **Research Engineering:** Leveraged **Pandas and NumPy** for vectorized mathematical transformations, significantly reducing computational overhead compared to traditional SQL for complex feature engineering.

---
*Updated: May 10, 2026*
