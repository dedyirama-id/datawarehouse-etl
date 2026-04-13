import pandas as pd
from sqlalchemy import create_engine, text, Numeric, BigInteger
import logging

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')

STAGING_URL = 'postgresql://postgres:postgres@localhost:30011/aw_staging'
DWH_URL = 'postgresql://postgres:postgres@localhost:30011/aw_dwh'

def drop_schema_cascade(engine, schema):
    logging.info(f"Dropping schema {schema} CASCADE in Data Warehouse to reset constraints...")
    with engine.connect() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        conn.execute(text(f"CREATE SCHEMA {schema}"))
        conn.commit()

def apply_constraints_star_schema(engine, schema):
    logging.info(f"Applying PK & FK constraints to {schema} schema in Data Warehouse...")
    with engine.connect() as conn:
        conn.execute(text(f'ALTER TABLE "{schema}"."DimVendor" ADD PRIMARY KEY ("VendorKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimProduct" ADD PRIMARY KEY ("ProductKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimEmployee" ADD PRIMARY KEY ("EmployeeKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimShipMethod" ADD PRIMARY KEY ("ShipMethodKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimDate" ADD PRIMARY KEY ("DateKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD PRIMARY KEY ("PurchaseOrderDetailID")'))
        
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_vendor FOREIGN KEY ("VendorKey") REFERENCES "{schema}"."DimVendor"("VendorKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_product FOREIGN KEY ("ProductKey") REFERENCES "{schema}"."DimProduct"("ProductKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_employee FOREIGN KEY ("EmployeeKey") REFERENCES "{schema}"."DimEmployee"("EmployeeKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_shipmethod FOREIGN KEY ("ShipMethodKey") REFERENCES "{schema}"."DimShipMethod"("ShipMethodKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_date FOREIGN KEY ("OrderDateKey") REFERENCES "{schema}"."DimDate"("DateKey")'))
        conn.commit()

def run_load():
    staging_engine = create_engine(STAGING_URL)
    dwh_engine = create_engine(DWH_URL)
    
    # List table yang akan dipindah ke DWH
    tables = ['DimVendor', 'DimProduct', 'DimEmployee', 'DimShipMethod', 'DimDate', 'FactPurchaseOrder']
    
    numeric_cols = [
        'UnitPrice', 'LineTotal', 'ReceivedQty', 'RejectedQty', 'StockedQty', 
        'SubTotalAllocated', 'TaxAmtAllocated', 'FreightAllocated', 'TotalDueAllocated'
    ]
    id_cols = [
        'VendorKey', 'ProductKey', 'EmployeeKey', 'ShipMethodKey', 'DateKey', 'OrderDateKey',
        'PurchaseOrderID', 'PurchaseOrderDetailID', 'OrderQty'
    ]

    try:
        # Reset schema DWH untuk menghindari error dependency
        drop_schema_cascade(dwh_engine, 'star_schema')

        for table_name in tables:
            logging.info(f"Loading {table_name} from Staging.star_schema to DWH.star_schema...")
            
            with staging_engine.connect() as conn:
                df = pd.read_sql(f'SELECT * FROM "star_schema"."{table_name}"', conn)
            
            dtype_map = {col: Numeric(18, 4) for col in numeric_cols if col in df.columns}
            for col in id_cols:
                if col in df.columns:
                    dtype_map[col] = BigInteger()
            
            with dwh_engine.connect() as conn:
                df.to_sql(table_name, conn, schema='star_schema', if_exists='replace', index=False, dtype=dtype_map)
        
        apply_constraints_star_schema(dwh_engine, 'star_schema')
                
        logging.info("Final Load with constraints successful!")

    except Exception as e:
        logging.error(f"Load phase failed: {e}")
        raise
    finally:
        staging_engine.dispose()
        dwh_engine.dispose()

run_load()
