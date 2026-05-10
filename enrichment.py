import pandas as pd
import numpy as np
import os
import logging
from dotenv import load_dotenv
from snowflake.connector import connect
from snowflake.connector.pandas_tools import write_pandas

# Configuration & Logging
load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def validate_dataframe(df):
    """Pandas Validation Block: Ensuring Data Quality before Enrichment"""
    logger.info("🛡️ Running Pandas Validation Gate...")
    
    # 1. Null Rate Check
    null_rates = df.isnull().mean()
    if null_rates.any() > 0.05:
        logger.warning(f"High Null Rates detected: \n{null_rates[null_rates > 0]}")
    
    # 2. Schema Integrity Check
    expected_cols = ['NPI', 'DRUG_NAME', 'TOTAL_DRUG_COST']
    for col in expected_cols:
        if col not in df.columns:
            raise ValueError(f"Missing critical column: {col}")

    # 3. Row Count Assertion
    if len(df) < 1000:
        raise ValueError("Data volume significantly lower than expected. Aborting.")
        
    logger.info(f"✅ Validation Passed: {len(df)} rows ready for processing.")

def enrich_for_research(df):
    """NumPy-Driven Enrichment: Handling Edge Cases & Scaling"""
    logger.info("🧠 Processing Mathematical Transformations...")

    # A. np.clip: Handle negative costs (data entry errors)
    # Clipping to 0 (min) and the 99th percentile (max) to prevent extreme outlier skew
    p99 = np.percentile(df['TOTAL_DRUG_COST'], 99)
    df['CLIPPED_COST'] = np.clip(df['TOTAL_DRUG_COST'], a_min=0, a_max=p99)

    # B. NumPy Vectorized Z-Score (Research Grade)
    # Using the clipped cost ensures the Z-score isn't ruined by a single corrupt outlier
    mean = np.mean(df['CLIPPED_COST'])
    std = np.std(df['CLIPPED_COST'])
    df['COST_Z_SCORE'] = (df['CLIPPED_COST'] - mean) / std

    # C. Log Transformation: Feature Engineering
    # Adding 1 (np.log1p) ensures we don't hit -infinity for 0 cost values
    df['LOG_COST'] = np.log1p(df['CLIPPED_COST'])

    return df

def main():
    conn = connect(
        user=os.getenv("SF_USER"),
        password=os.getenv("SF_PASSWORD"),
        account=os.getenv("SF_ACCOUNT"),
        warehouse=os.getenv("SF_WAREHOUSE"),
        database="CMS_DW",
        schema="STAGING"
    )
    
    try:
        # 1. Extract from STAGING
        raw_query = "SELECT * FROM STG_DRUG_CLAIMS"
        df_raw = pd.read_sql(raw_query, conn)

        # 2. Validate & Transform
        validate_dataframe(df_raw)
        df_gold = enrich_for_research(df_raw)

        # 3. Load to GOLD Schema in Snowflake
        # write_pandas is the pro-way: it chunks data and uses PUT/COPY internally
        logger.info("🏗️ Writing Enriched Data to GOLD Schema...")
        success, nchunks, nrows, _ = write_pandas(
            conn=conn,
            df=df_gold,
            table_name='FACT_CLAIMS_ENRICHED',
            database='CMS_DW',
            schema='ANALYTICS',
            auto_create_table=True, # Good for iterative research
            overwrite=True
        )
        
        logger.info(f"✨ Successfully wrote {nrows} rows to CMS_DW.ANALYTICS.FACT_CLAIMS_ENRICHED")

    finally:
        conn.close()

if __name__ == "__main__":
    main()