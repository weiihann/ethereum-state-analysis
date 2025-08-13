# %%
from database_utils import run_query, check_table_exists_and_count, should_process_table
from config import FORCE_RECREATE

### DROP TABLES ###
DROP_QUERIES = {
    'contracts_grouped_local': "DROP TABLE IF EXISTS default.contracts_grouped_local on cluster '{cluster}' SYNC;",
    'contracts_grouped': "DROP TABLE IF EXISTS default.contracts_grouped on cluster '{cluster}' SYNC;",
    'contracts_local': "DROP TABLE IF EXISTS default.contracts_local on cluster '{cluster}' SYNC;",
    'contracts': "DROP TABLE IF EXISTS default.contracts on cluster '{cluster}' SYNC;",
    'eoa_local': "DROP TABLE IF EXISTS default.eoa_local on cluster '{cluster}' SYNC;",
    'eoa': "DROP TABLE IF EXISTS default.eoa on cluster '{cluster}' SYNC;",
    'erc20_local': "DROP TABLE IF EXISTS default.erc20_contracts_local on cluster '{cluster}' SYNC;",
    'erc20': "DROP TABLE IF EXISTS default.erc20_contracts on cluster '{cluster}' SYNC;",
    'erc721_local': "DROP TABLE IF EXISTS default.erc721_contracts_local on cluster '{cluster}' SYNC;",
    'erc721': "DROP TABLE IF EXISTS default.erc721_contracts on cluster '{cluster}' SYNC;"
}

### CREATE TABLES ###
CREATE_QUERIES = {
    'contracts_grouped_local': """
CREATE TABLE default.contracts_grouped_local on cluster '{cluster}' (
    address String,
    total_storage_slots UInt64,
    min_slot_lifespan UInt64,
    max_slot_lifespan UInt64,
    avg_slot_lifespan UInt64,
    q25_slot_lifespan UInt64,
    q50_slot_lifespan UInt64,
    q75_slot_lifespan UInt64,
    q90_slot_lifespan UInt64,
    q95_slot_lifespan UInt64,
    zero_lifespan_slots UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(total_storage_slots, 1000000)
ORDER BY (address);
""",
    'contracts_grouped': """
CREATE TABLE default.contracts_grouped on cluster '{cluster}' AS default.contracts_grouped_local
ENGINE = Distributed('{cluster}', default, contracts_grouped_local, cityHash64(address));
""",
    'contracts_local': """
CREATE TABLE default.contracts_local on cluster '{cluster}' (
    address String,
    n_code_bytes UInt32,
    first_access_block UInt64,
    lifespan UInt64,
    total_storage_slots UInt64,
    min_slot_lifespan UInt64,
    max_slot_lifespan UInt64,
    avg_slot_lifespan UInt64,
    q25_slot_lifespan UInt64,
    q50_slot_lifespan UInt64,
    q75_slot_lifespan UInt64,
    q90_slot_lifespan UInt64,
    q95_slot_lifespan UInt64,
    zero_lifespan_slots UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
""",
    'contracts': """
CREATE TABLE default.contracts on cluster '{cluster}' AS default.contracts_local
ENGINE = Distributed('{cluster}', default, contracts_local, cityHash64(address));
""",
    'eoa_local': """
CREATE TABLE default.eoa_local on cluster '{cluster}' (
    address String,
    lifespan UInt64,
    first_access_block UInt64,
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
""",
    'eoa': """
CREATE TABLE default.eoa on cluster '{cluster}' AS default.eoa_local
ENGINE = Distributed('{cluster}', default, eoa_local, cityHash64(address));
""",
    'erc20_local': """
CREATE TABLE default.erc20_contracts_local on cluster '{cluster}' (
    address String,
    lifespan UInt64,
    first_access_block UInt64,
    total_storage_slots UInt64,
    min_slot_lifespan UInt64,
    max_slot_lifespan UInt64,
    avg_slot_lifespan UInt64,
    q25_slot_lifespan UInt64,
    q50_slot_lifespan UInt64,
    q75_slot_lifespan UInt64,
    q90_slot_lifespan UInt64,
    q95_slot_lifespan UInt64,
    zero_lifespan_slots UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_percentage Float64,
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
""",
    'erc20': """
CREATE TABLE default.erc20_contracts on cluster '{cluster}' AS default.erc20_contracts_local
ENGINE = Distributed('{cluster}', default, erc20_contracts_local, cityHash64(address));
""",
    'erc721_local': """
CREATE TABLE default.erc721_contracts_local on cluster '{cluster}' (
    address String,
    lifespan UInt64,
    first_access_block UInt64,
    total_storage_slots UInt64,
    min_slot_lifespan UInt64,
    max_slot_lifespan UInt64,
    avg_slot_lifespan UInt64,
    q25_slot_lifespan UInt64,
    q50_slot_lifespan UInt64,
    q75_slot_lifespan UInt64,
    q90_slot_lifespan UInt64,
    q95_slot_lifespan UInt64,
    zero_lifespan_slots UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
""",
    'erc721': """
CREATE TABLE default.erc721_contracts on cluster '{cluster}' AS default.erc721_contracts_local
ENGINE = Distributed('{cluster}', default, erc721_contracts_local, cityHash64(address));
"""
}

### INSERT TABLES ###
INSERT_QUERIES = {
    'contracts_grouped': """
INSERT INTO default.contracts_grouped
WITH storage_stats AS (
    SELECT 
        address,
        COUNT(*) as total_storage_slots,
        MIN(lifespan) as min_slot_lifespan,
        MAX(lifespan) as max_slot_lifespan,
        AVG(lifespan) as avg_slot_lifespan,
        quantile(0.25)(lifespan) as q25_slot_lifespan,
        quantile(0.5)(lifespan) as q50_slot_lifespan,
        quantile(0.75)(lifespan) as q75_slot_lifespan,
        quantile(0.90)(lifespan) as q90_slot_lifespan,
        quantile(0.95)(lifespan) as q95_slot_lifespan,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_slots
    FROM default.storage_lifespan FINAL
    GROUP BY address
)
SELECT 
    address,
    total_storage_slots,
    min_slot_lifespan,
    max_slot_lifespan,
    avg_slot_lifespan,
    q25_slot_lifespan,
    q50_slot_lifespan,
    q75_slot_lifespan,
    q90_slot_lifespan,
    q95_slot_lifespan,
    zero_lifespan_slots,
    zero_lifespan_slots * 100.0 / total_storage_slots as zero_lifespan_percentage,
    total_storage_slots - zero_lifespan_slots as non_zero_lifespan_slots,
    (total_storage_slots - zero_lifespan_slots) * 100.0 / total_storage_slots as non_zero_lifespan_percentage
FROM storage_stats
""",
    'contracts': """
INSERT INTO default.contracts
WITH contract_info AS (
    SELECT 
        DISTINCT contract_address as address,
        min(n_code_bytes) as n_code_bytes
    FROM default.canonical_execution_contracts FINAL
    GROUP BY contract_address
    HAVING n_code_bytes > 0
),
contracts_with_lifespan AS (
    SELECT
        al.address,
        al.lifespan,
        ci.n_code_bytes
    FROM default.accounts_lifespan as al FINAL
    GLOBAL INNER JOIN contract_info as ci ON al.address = ci.address
),
contracts_with_first_access AS (
    SELECT 
        cwl.address, 
        cwl.n_code_bytes, 
        cwl.lifespan, 
        aa.first_access_block 
    FROM contracts_with_lifespan as cwl
    GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
        ON cwl.address = aa.address
)
SELECT 
    cwfa.address,
    cwfa.n_code_bytes,
    cwfa.first_access_block,
    cwfa.lifespan,
    cg.total_storage_slots,
    cg.min_slot_lifespan,
    cg.max_slot_lifespan,
    cg.avg_slot_lifespan,
    cg.q25_slot_lifespan,
    cg.q50_slot_lifespan,
    cg.q75_slot_lifespan,
    cg.q90_slot_lifespan,
    cg.q95_slot_lifespan,
    cg.zero_lifespan_slots,
    cg.zero_lifespan_percentage,
    cg.non_zero_lifespan_slots,
    cg.non_zero_lifespan_percentage
FROM contracts_with_first_access as cwfa
GLOBAL LEFT JOIN default.contracts_grouped as cg 
    ON cwfa.address = cg.address
""",
    'eoa': """
INSERT INTO default.eoa
WITH contract_addresses AS (
    SELECT DISTINCT contract_address as address
    FROM default.canonical_execution_contracts FINAL
),
eoa_accounts AS (
    SELECT 
        al.address,
        al.lifespan
    FROM default.accounts_lifespan as al FINAL
    GLOBAL ANTI JOIN contract_addresses as ca ON al.address = ca.address
)
SELECT 
    ea.address, 
    ea.lifespan, 
    aa.first_access_block
FROM eoa_accounts as ea
GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
    ON ea.address = aa.address
""",
    'erc20': """
INSERT INTO default.erc20_contracts
WITH erc20_addresses AS (
    SELECT DISTINCT erc20 as address
    FROM default.canonical_execution_erc20_transfers FINAL
),
erc20_with_lifespan AS (
    SELECT 
        al.address, 
        al.lifespan
    FROM default.accounts_lifespan as al FINAL
    GLOBAL INNER JOIN erc20_addresses as ea ON al.address = ea.address
),
erc20_with_first_access AS (
    SELECT 
        ewl.address, 
        ewl.lifespan, 
        aa.first_access_block
    FROM erc20_with_lifespan as ewl
    GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
        ON ewl.address = aa.address
)
SELECT 
    ewfa.address, 
    ewfa.lifespan, 
    ewfa.first_access_block,
    cg.total_storage_slots,
    cg.min_slot_lifespan,
    cg.max_slot_lifespan,
    cg.avg_slot_lifespan,
    cg.q25_slot_lifespan,
    cg.q50_slot_lifespan,
    cg.q75_slot_lifespan,
    cg.q90_slot_lifespan,
    cg.q95_slot_lifespan,
    cg.zero_lifespan_slots,
    cg.zero_lifespan_percentage,
    cg.non_zero_lifespan_slots,
    cg.non_zero_lifespan_percentage
FROM erc20_with_first_access as ewfa
GLOBAL LEFT JOIN default.contracts_grouped as cg 
    ON ewfa.address = cg.address
""",
    'erc721': """
INSERT INTO default.erc721_contracts
WITH erc721_addresses AS (
    SELECT DISTINCT erc20 as address  -- Note: column is named 'erc20' in the schema
    FROM default.canonical_execution_erc721_transfers FINAL
),
erc721_with_lifespan AS (
    SELECT 
        al.address, 
        al.lifespan
    FROM default.accounts_lifespan as al FINAL
    GLOBAL INNER JOIN erc721_addresses as ea ON al.address = ea.address
),
erc721_with_first_access AS (
    SELECT 
        ewl.address, 
        ewl.lifespan, 
        aa.first_access_block
    FROM erc721_with_lifespan as ewl
    GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
        ON ewl.address = aa.address
)
SELECT 
    ewfa.address, 
    ewfa.lifespan, 
    ewfa.first_access_block,
    cg.total_storage_slots,
    cg.min_slot_lifespan,
    cg.max_slot_lifespan,
    cg.avg_slot_lifespan,
    cg.q25_slot_lifespan,
    cg.q50_slot_lifespan,
    cg.q75_slot_lifespan,
    cg.q90_slot_lifespan,
    cg.q95_slot_lifespan,
    cg.zero_lifespan_slots,
    cg.zero_lifespan_percentage,
    cg.non_zero_lifespan_slots,
    cg.non_zero_lifespan_percentage
FROM erc721_with_first_access as ewfa
GLOBAL LEFT JOIN default.contracts_grouped as cg 
    ON ewfa.address = cg.address
"""
}

def process_table(table_name, local_table, distributed_table, insert_query):
    """Process a table by dropping, creating, and inserting data"""
    needs_processing = should_process_table(table_name, FORCE_RECREATE)
    
    if needs_processing:
        print(f"\n=== Processing {table_name.title()} Table ===")
        
        # Drop existing tables
        print(f"Dropping existing {table_name} tables...")
        drop_queries = [DROP_QUERIES[local_table], DROP_QUERIES[distributed_table]]
        for query in drop_queries:
            try:
                run_query(query)
                print("✓ Drop query executed successfully")
            except Exception as e:
                print(f"✗ Drop query failed: {e}")
        
        # Create new tables
        print(f"Creating {table_name} tables...")
        create_queries = [CREATE_QUERIES[local_table], CREATE_QUERIES[distributed_table]]
        for query in create_queries:
            try:
                run_query(query)
                print("✓ Create query executed successfully")
            except Exception as e:
                print(f"✗ Create query failed: {e}")
        
        # Insert data
        print(f"Inserting {table_name} data...")
        try:
            run_query(insert_query)
            new_count = check_table_exists_and_count(table_name)
            print(f"✓ Insert completed - {new_count:,} {table_name} inserted")
        except Exception as e:
            print(f"✗ Insert query failed: {e}")
    else:
        print(f"{table_name.title()} table processing skipped")

def setup_all_tables():
    """Setup all required tables for analysis"""
    print("=== Checking Table Status ===")
    
    # Check status
    contracts_grouped_needs_processing = should_process_table("contracts_grouped", FORCE_RECREATE)
    contracts_needs_processing = should_process_table("contracts", FORCE_RECREATE)
    eoa_needs_processing = should_process_table("eoa", FORCE_RECREATE)
    erc20_needs_processing = should_process_table("erc20_contracts", FORCE_RECREATE)
    erc721_needs_processing = should_process_table("erc721_contracts", FORCE_RECREATE)
    
    # Process each table
    if contracts_grouped_needs_processing:
        process_table("contracts_grouped", "contracts_grouped_local", "contracts_grouped", 
                     INSERT_QUERIES["contracts_grouped"])
    
    if contracts_needs_processing:
        process_table("contracts", "contracts_local", "contracts", 
                     INSERT_QUERIES["contracts"])
    
    if eoa_needs_processing:
        process_table("eoa", "eoa_local", "eoa", 
                     INSERT_QUERIES["eoa"])
    
    if erc20_needs_processing:
        process_table("erc20_contracts", "erc20_local", "erc20", 
                     INSERT_QUERIES["erc20"])
    
    if erc721_needs_processing:
        process_table("erc721_contracts", "erc721_local", "erc721", 
                     INSERT_QUERIES["erc721"])
    
    # Final status
    print("\n=== Final Table Status ===")
    contracts_final_count = check_table_exists_and_count("contracts")
    eoa_final_count = check_table_exists_and_count("eoa")
    erc20_final_count = check_table_exists_and_count("erc20_contracts")
    erc721_final_count = check_table_exists_and_count("erc721_contracts")
    print(f"Contracts table: {contracts_final_count:,} rows")
    print(f"EOA table: {eoa_final_count:,} rows")
    print(f"ERC20 table: {erc20_final_count:,} rows")
    print(f"ERC721 table: {erc721_final_count:,} rows") 