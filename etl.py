import pandas as pd
from sqlalchemy import create_engine, text
import logging

logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')

SRC_URL = 'postgresql://postgres:postgres@localhost:30011/aw_oltp'
DST_URL = 'postgresql://postgres:postgres@localhost:30011/aw_dwh'

src_engine = create_engine(SRC_URL)
dst_engine = create_engine(DST_URL)

try:
    # EXTRACT
    logging.info("Extracting source tables from OLTP...")
    with src_engine.connect() as conn:
        pod = pd.read_sql('SELECT * FROM purchasing.purchaseorderdetail', conn)
        poh = pd.read_sql('SELECT * FROM purchasing.purchaseorderheader', conn)
        vendor = pd.read_sql('SELECT * FROM purchasing.vendor', conn)
        product = pd.read_sql('SELECT * FROM production.product', conn)
        employee = pd.read_sql('SELECT * FROM humanresources.employee', conn)
        shipmethod = pd.read_sql('SELECT * FROM purchasing.shipmethod', conn)

    # TRANSFORM DIMENSIONS
    logging.info("Transforming Dimensions...")
    
    dim_vendor = vendor[['businessentityid', 'accountnumber', 'name', 'creditrating', 'preferredvendorstatus', 'activeflag']].copy()
    dim_vendor.insert(0, 'vendorkey', range(1, 1 + len(dim_vendor)))

    dim_product = product[['productid', 'name', 'productnumber']].copy()
    dim_product.insert(0, 'productkey', range(1, 1 + len(dim_product)))

    dim_employee = employee[['businessentityid', 'jobtitle']].copy()
    dim_employee.insert(0, 'employeekey', range(1, 1 + len(dim_employee)))

    dim_ship_method = shipmethod[['shipmethodid', 'name']].copy()
    dim_ship_method.insert(0, 'shipmethodkey', range(1, 1 + len(dim_ship_method)))

    # TRANSFORM FACT (FactPurchaseOrder)
    logging.info("Transforming FactPurchaseOrder with lookups and allocations...")
    
    fact = pd.merge(pod, poh, on='purchaseorderid', suffixes=('_pod', '_poh'))
    
    # Calculate linetotal: orderqty * unitprice
    fact['linetotal'] = fact['orderqty'] * fact['unitprice']
    
    # Calculate stockedqty: receivedqty - rejectedqty
    fact['stockedqty'] = fact['receivedqty'] - fact['rejectedqty']
    
    fact = fact.merge(dim_vendor[['vendorkey', 'businessentityid']], left_on='vendorid', right_on='businessentityid', how='left')
    fact = fact.merge(dim_product[['productkey', 'productid']], on='productid', how='left')
    fact = fact.merge(dim_employee[['employeekey', 'businessentityid']], left_on='employeeid', right_on='businessentityid', how='left')
    fact = fact.merge(dim_ship_method[['shipmethodkey', 'shipmethodid']], on='shipmethodid', how='left')
    
    fact['orderdatekey'] = pd.to_datetime(fact['orderdate']).dt.strftime('%Y%m%d').astype(int)
    
    fact['header_total_line'] = fact.groupby('purchaseorderid')['linetotal'].transform('sum')
    
    fact['proportion'] = fact.apply(lambda x: x['linetotal'] / x['header_total_line'] if x['header_total_line'] > 0 else 0, axis=1)
    
    fact['subtotal_allocated'] = fact['subtotal'] * fact['proportion']
    fact['taxamt_allocated'] = fact['taxamt'] * fact['proportion']
    fact['freight_allocated'] = fact['freight'] * fact['proportion']
    
    if 'totaldue' not in fact.columns:
        fact['totaldue'] = fact['subtotal'] + fact['taxamt'] + fact['freight']
        
    fact['totaldue_allocated'] = fact['totaldue'] * fact['proportion']

    fact_purchase_order = fact[[
        'purchaseorderid', 'purchaseorderdetailid', 'orderdatekey', 'vendorkey', 
        'productkey', 'employeekey', 'shipmethodkey', 'orderqty', 'unitprice', 
        'linetotal', 'receivedqty', 'rejectedqty', 'stockedqty', 
        'subtotal_allocated', 'taxamt_allocated', 'freight_allocated', 'totaldue_allocated'
    ]]

    # LOAD
    SCHEMA_NAME = "star_schema"
    logging.info(f"Loading tables into target schema '{SCHEMA_NAME}'...")
    
    with dst_engine.connect() as conn:
        # Create schema
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}"))
        conn.commit()

        # Load Dimensions
        logging.info("Loading Dimensions...")
        dim_vendor.to_sql('DimVendor', conn, schema=SCHEMA_NAME, if_exists='replace', index=False)
        dim_product.to_sql('DimProduct', conn, schema=SCHEMA_NAME, if_exists='replace', index=False)
        dim_employee.to_sql('DimEmployee', conn, schema=SCHEMA_NAME, if_exists='replace', index=False)
        dim_ship_method.to_sql('DimShipMethod', conn, schema=SCHEMA_NAME, if_exists='replace', index=False)
        
        # Load Fact
        logging.info("Loading Fact table...")
        fact_purchase_order.to_sql('FactPurchaseOrder', conn, schema=SCHEMA_NAME, if_exists='replace', index=False)

    logging.info("Full Star Schema ETL process completed successfully!")

except Exception as e:
    logging.error(f"ETL Process Failed: {e}")
finally:
    # Cleanup resources
    src_engine.dispose()
    dst_engine.dispose()