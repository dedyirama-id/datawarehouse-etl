import pandas as pd
from sqlalchemy import create_engine, text, Numeric
import logging

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')

STAGING_URL = 'postgresql://postgres:postgres@localhost:30011/aw_staging'
DWH_URL = 'postgresql://postgres:postgres@localhost:30011/aw_dwh'

def run_load():
    staging_engine = create_engine(STAGING_URL)
    dwh_engine = create_engine(DWH_URL)
    
    tables = ['DimVendor', 'DimProduct', 'DimEmployee', 'DimShipMethod', 'DimDate', 'FactPurchaseOrder']
    
    numeric_cols = [
        'UnitPrice', 'LineTotal', 'ReceivedQty', 'RejectedQty', 'StockedQty', 
        'SubTotalAllocated', 'TaxAmtAllocated', 'FreightAllocated', 'TotalDueAllocated'
    ]

    try:
        with dwh_engine.connect() as conn:
            logging.info("Ensuring 'star_schema' exists in Data Warehouse...")
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS star_schema"))
            conn.commit()

        for table_name in tables:
            logging.info(f"Loading {table_name} from Staging.star_schema to DWH.star_schema...")
            
            with staging_engine.connect() as conn:
                df = pd.read_sql(f'SELECT * FROM "star_schema"."{table_name}"', conn)
            
            dtype_map = {col: Numeric(18, 4) for col in numeric_cols if col in df.columns}
            
            with dwh_engine.connect() as conn:
                df.to_sql(table_name, conn, schema='star_schema', if_exists='replace', index=False, dtype=dtype_map)
                
        logging.info("Final Load with DimDate successful!")

    except Exception as e:
        logging.error(f"Load phase failed: {e}")
        raise
    finally:
        staging_engine.dispose()
        dwh_engine.dispose()

if __name__ == "__main__":
    run_load()
