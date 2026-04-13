import pandas as pd
from sqlalchemy import create_engine, text, Numeric, BigInteger
import logging

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')

OLTP_URL = 'postgresql://postgres:postgres@localhost:30011/aw_oltp'
STAGING_URL = 'postgresql://postgres:postgres@localhost:30011/aw_staging'

def store_to_staging(df, table_name, engine, schema):
    numeric_cols = [
        'UnitPrice', 'LineTotal', 'ReceivedQty', 'RejectedQty', 'StockedQty', 
        'SubTotalAllocated', 'TaxAmtAllocated', 'FreightAllocated', 'TotalDueAllocated'
    ]
    id_cols = [
        'purchaseorderid', 'purchaseorderdetailid', 'vendorid', 'productid', 
        'employeeid', 'shipmethodid', 'businessentityid', 'BusinessEntityID', 
        'VendorKey', 'ProductKey', 'EmployeeKey', 'ShipMethodKey', 'OrderDateKey',
        'PurchaseOrderID', 'PurchaseOrderDetailID', 'OrderQty', 'DateKey'
    ]
    
    dtype_map = {col: Numeric(18, 4) for col in numeric_cols if col in df.columns}
    for col in id_cols:
        if col in df.columns:
            dtype_map[col] = BigInteger()
            
    with engine.connect() as conn:
        df.to_sql(table_name, conn, schema=schema, if_exists='replace', index=False, dtype=dtype_map)

def apply_constraints_purchasing(engine, schema):
    logging.info(f"Applying PK & FK constraints to {schema} schema in staging (with NOT VALID for messy data)...")
    with engine.connect() as conn:
        conn.execute(text(f"ALTER TABLE {schema}.vendor ADD PRIMARY KEY (businessentityid)"))
        conn.execute(text(f"ALTER TABLE {schema}.product ADD PRIMARY KEY (productid)"))
        conn.execute(text(f"ALTER TABLE {schema}.employee ADD PRIMARY KEY (businessentityid)"))
        conn.execute(text(f"ALTER TABLE {schema}.shipmethod ADD PRIMARY KEY (shipmethodid)"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderheader ADD PRIMARY KEY (purchaseorderid)"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderdetail ADD PRIMARY KEY (purchaseorderdetailid)"))
        
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderheader ADD CONSTRAINT fk_poh_vendor FOREIGN KEY (vendorid) REFERENCES {schema}.vendor(businessentityid) NOT VALID"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderheader ADD CONSTRAINT fk_poh_employee FOREIGN KEY (employeeid) REFERENCES {schema}.employee(businessentityid) NOT VALID"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderheader ADD CONSTRAINT fk_poh_shipmethod FOREIGN KEY (shipmethodid) REFERENCES {schema}.shipmethod(shipmethodid) NOT VALID"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderdetail ADD CONSTRAINT fk_pod_poh FOREIGN KEY (purchaseorderid) REFERENCES {schema}.purchaseorderheader(purchaseorderid) NOT VALID"))
        conn.execute(text(f"ALTER TABLE {schema}.purchaseorderdetail ADD CONSTRAINT fk_pod_product FOREIGN KEY (productid) REFERENCES {schema}.product(productid) NOT VALID"))
        conn.commit()

def apply_constraints_star_schema(engine, schema):
    logging.info(f"Applying PK & FK constraints to {schema} schema...")
    with engine.connect() as conn:
        conn.execute(text(f'ALTER TABLE "{schema}"."DimVendor" ADD PRIMARY KEY ("VendorKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimProduct" ADD PRIMARY KEY ("ProductKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimEmployee" ADD PRIMARY KEY ("EmployeeKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimShipMethod" ADD PRIMARY KEY ("ShipMethodKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."DimDate" ADD PRIMARY KEY ("DateKey")'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD PRIMARY KEY ("PurchaseOrderDetailID")'))
        
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_vendor FOREIGN KEY ("VendorKey") REFERENCES "{schema}"."DimVendor"("VendorKey") NOT VALID'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_product FOREIGN KEY ("ProductKey") REFERENCES "{schema}"."DimProduct"("ProductKey") NOT VALID'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_employee FOREIGN KEY ("EmployeeKey") REFERENCES "{schema}"."DimEmployee"("EmployeeKey") NOT VALID'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_shipmethod FOREIGN KEY ("ShipMethodKey") REFERENCES "{schema}"."DimShipMethod"("ShipMethodKey") NOT VALID'))
        conn.execute(text(f'ALTER TABLE "{schema}"."FactPurchaseOrder" ADD CONSTRAINT fk_fact_date FOREIGN KEY ("OrderDateKey") REFERENCES "{schema}"."DimDate"("DateKey") NOT VALID'))
        conn.commit()

def generate_dim_date():
    logging.info("Generating DimDate data...")
    start_date = '2010-01-01'
    end_date = '2025-12-31'
    dates = pd.date_range(start=start_date, end=end_date)
    
    df = pd.DataFrame({
        'DateKey': dates.strftime('%Y%m%d').astype(int),
        'FullDate': dates,
        'Day': dates.day,
        'Month': dates.month,
        'MonthName': dates.strftime('%B'),
        'Quarter': dates.quarter,
        'Year': dates.year,
        'DayOfWeek': dates.dayofweek + 1,
        'DayName': dates.strftime('%A')
    })
    return df

def drop_schema_cascade(engine, schema):
    logging.info(f"Dropping schema {schema} CASCADE to reset constraints...")
    with engine.connect() as conn:
        conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        conn.execute(text(f"CREATE SCHEMA {schema}"))
        conn.commit()

def copy_raw_to_staging(oltp_engine, staging_engine):
    logging.info("Step 1: Copying raw tables from OLTP to Staging (purchasing schema)...")
    
    # Reset schema for clean load
    drop_schema_cascade(staging_engine, 'purchasing')
    
    with staging_engine.connect() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS star_schema"))
        conn.commit()

    tables_to_copy = [
        ('purchasing.purchaseorderdetail', 'purchaseorderdetail'),
        ('purchasing.purchaseorderheader', 'purchaseorderheader'),
        ('purchasing.vendor', 'vendor'),
        ('production.product', 'product'),
        ('humanresources.employee', 'employee'),
        ('purchasing.shipmethod', 'shipmethod')
    ]

    with oltp_engine.connect() as conn:
        for source_table, target_table in tables_to_copy:
            logging.info(f"  Copying {source_table}...")
            df = pd.read_sql(f'SELECT * FROM {source_table}', conn)
            store_to_staging(df, target_table, staging_engine, 'purchasing')
    
    apply_constraints_purchasing(staging_engine, 'purchasing')

def extract_from_staging(staging_engine):
    logging.info("Step 2: Extracting data from Staging (purchasing schema) for transformation...")
    
    with staging_engine.connect() as conn:
        pod = pd.read_sql('SELECT * FROM purchasing.purchaseorderdetail', conn)
        poh = pd.read_sql('SELECT * FROM purchasing.purchaseorderheader', conn)
        vendor = pd.read_sql('SELECT * FROM purchasing.vendor', conn)
        product = pd.read_sql('SELECT * FROM purchasing.product', conn)
        employee = pd.read_sql('SELECT * FROM purchasing.employee', conn)
        shipmethod = pd.read_sql('SELECT * FROM purchasing.shipmethod', conn)
    
    return pod, poh, vendor, product, employee, shipmethod

def transform_data(pod, poh, vendor, product, employee, shipmethod):
    logging.info("Step 3: Performing transformations...")
    
    dim_vendor = vendor[['businessentityid', 'accountnumber', 'name', 'creditrating', 'preferredvendorstatus', 'activeflag']].copy()
    dim_vendor.columns = ['BusinessEntityID', 'AccountNumber', 'Name', 'CreditRating', 'PreferredVendorStatus', 'ActiveFlag']
    dim_vendor.insert(0, 'VendorKey', range(1, 1 + len(dim_vendor)))

    dim_product = product[['productid', 'name', 'productnumber']].copy()
    dim_product.columns = ['ProductID', 'Name', 'ProductNumber']
    dim_product.insert(0, 'ProductKey', range(1, 1 + len(dim_product)))

    dim_employee = employee[['businessentityid', 'jobtitle']].copy()
    dim_employee.columns = ['BusinessEntityID', 'JobTitle']
    dim_employee.insert(0, 'EmployeeKey', range(1, 1 + len(dim_employee)))

    dim_ship_method = shipmethod[['shipmethodid', 'name']].copy()
    dim_ship_method.columns = ['ShipMethodID', 'Name']
    dim_ship_method.insert(0, 'ShipMethodKey', range(1, 1 + len(dim_ship_method)))

    dim_date = generate_dim_date()

    fact = pd.merge(pod, poh, on='purchaseorderid', suffixes=('_pod', '_poh'))
    
    fact = fact.merge(dim_vendor[['VendorKey', 'BusinessEntityID']], left_on='vendorid', right_on='BusinessEntityID', how='left')
    fact = fact.merge(dim_product[['ProductKey', 'ProductID']], left_on='productid', right_on='ProductID', how='left')
    fact = fact.merge(dim_employee[['EmployeeKey', 'BusinessEntityID']], left_on='employeeid', right_on='BusinessEntityID', how='left')
    fact = fact.merge(dim_ship_method[['ShipMethodKey', 'ShipMethodID']], left_on='shipmethodid', right_on='ShipMethodID', how='left')
    
    fact['OrderDateKey'] = pd.to_datetime(fact['orderdate']).dt.strftime('%Y%m%d').astype(int)
    
    fact['LineTotal'] = fact['orderqty'] * fact['unitprice']
    fact['StockedQty'] = fact['receivedqty'] - fact['rejectedqty']
    
    fact['header_total_line'] = fact.groupby('purchaseorderid')['LineTotal'].transform('sum')
    fact['proportion'] = fact.apply(lambda x: x['LineTotal'] / x['header_total_line'] if x['header_total_line'] > 0 else 0, axis=1)
    
    fact['SubTotalAllocated'] = fact['subtotal'] * fact['proportion']
    fact['TaxAmtAllocated'] = fact['taxamt'] * fact['proportion']
    fact['FreightAllocated'] = fact['freight'] * fact['proportion']
    
    if 'totaldue' not in fact.columns:
        total_due_base = fact['subtotal'] + fact['taxamt'] + fact['freight']
    else:
        total_due_base = fact['totaldue']
    fact['TotalDueAllocated'] = total_due_base * fact['proportion']

    fact_purchase_order = fact[[
        'purchaseorderid', 'purchaseorderdetailid', 'OrderDateKey', 'VendorKey', 
        'ProductKey', 'EmployeeKey', 'ShipMethodKey', 'orderqty', 'unitprice', 
        'LineTotal', 'receivedqty', 'rejectedqty', 'StockedQty', 
        'SubTotalAllocated', 'TaxAmtAllocated', 'FreightAllocated', 'TotalDueAllocated'
    ]]
    fact_purchase_order.columns = [
        'PurchaseOrderID', 'PurchaseOrderDetailID', 'OrderDateKey', 'VendorKey', 
        'ProductKey', 'EmployeeKey', 'ShipMethodKey', 'OrderQty', 'UnitPrice', 
        'LineTotal', 'ReceivedQty', 'RejectedQty', 'StockedQty', 
        'SubTotalAllocated', 'TaxAmtAllocated', 'FreightAllocated', 'TotalDueAllocated'
    ]

    return dim_vendor, dim_product, dim_employee, dim_ship_method, dim_date, fact_purchase_order

def load_to_star_schema(staging_engine, dim_vendor, dim_product, dim_employee, dim_ship_method, dim_date, fact_purchase_order):
    logging.info("Step 4: Loading transformed tables into Staging (star_schema schema)...")
    
    # Reset schema for clean load
    drop_schema_cascade(staging_engine, 'star_schema')
    
    store_to_staging(dim_vendor, 'DimVendor', staging_engine, 'star_schema')
    store_to_staging(dim_product, 'DimProduct', staging_engine, 'star_schema')
    store_to_staging(dim_employee, 'DimEmployee', staging_engine, 'star_schema')
    store_to_staging(dim_ship_method, 'DimShipMethod', staging_engine, 'star_schema')
    store_to_staging(dim_date, 'DimDate', staging_engine, 'star_schema')
    store_to_staging(fact_purchase_order, 'FactPurchaseOrder', staging_engine, 'star_schema')
    
    apply_constraints_star_schema(staging_engine, 'star_schema')

def run():
    oltp_engine = create_engine(OLTP_URL)
    staging_engine = create_engine(STAGING_URL)
    
    try:
        copy_raw_to_staging(oltp_engine, staging_engine)
        pod, poh, vendor, product, employee, shipmethod = extract_from_staging(staging_engine)
        dim_vendor, dim_product, dim_employee, dim_ship_method, dim_date, fact_purchase_order = transform_data(
            pod, poh, vendor, product, employee, shipmethod
        )
        load_to_star_schema(staging_engine, dim_vendor, dim_product, dim_employee, dim_ship_method, dim_date, fact_purchase_order)
        logging.info("Full Extract & Transform process completed successfully!")
    except Exception as e:
        logging.error(f"Process failed: {e}")
        raise
    finally:
        oltp_engine.dispose()
        staging_engine.dispose()

run()
