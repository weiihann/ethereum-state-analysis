# %% CONFIGURATION
from dotenv import load_dotenv
import os
from sqlalchemy import create_engine

# Load environment variables
load_dotenv()

# Database configuration
USERNAME = "default"
PASSWORD = ""
URL = "192.168.1.252"
PROTOCOL = "http"

# Create database URL
DB_URL = f"clickhouse+http://{USERNAME}:{PASSWORD}@{URL}/default?protocol={PROTOCOL}"

# Create database engine
ENGINE = create_engine(DB_URL)

# Analysis configuration
FORCE_RECREATE = False  # Set to True to force recreation even if tables exist with data
CURRENT_MAX_BLOCK = 22431083  # Current max block for calculations 

# %% IMPORTS
import pandas as pd
from sqlalchemy import text

# %% TABLE MANAGER
### DROP TABLES ###
DROP_QUERIES = {
    'accounts_lifespan_local_v2': "DROP TABLE IF EXISTS default.accounts_lifespan_local_v2 on cluster '{cluster}' SYNC;",
    'accounts_lifespan_v2': "DROP TABLE IF EXISTS default.accounts_lifespan_v2 on cluster '{cluster}' SYNC;",
    'contracts_grouped_local': "DROP TABLE IF EXISTS default.contracts_grouped_local on cluster '{cluster}' SYNC;",
    'contracts_grouped': "DROP TABLE IF EXISTS default.contracts_grouped on cluster '{cluster}' SYNC;",
    'contracts_local': "DROP TABLE IF EXISTS default.contracts_local on cluster '{cluster}' SYNC;",
    'contracts': "DROP TABLE IF EXISTS default.contracts on cluster '{cluster}' SYNC;",
    'contracts_by_code_hash_local': "DROP TABLE IF EXISTS default.contracts_by_code_hash_local on cluster '{cluster}' SYNC;",
    'contracts_by_code_hash': "DROP TABLE IF EXISTS default.contracts_by_code_hash on cluster '{cluster}' SYNC;",
    'contracts_by_deployer_local': "DROP TABLE IF EXISTS default.contracts_by_deployer_local on cluster '{cluster}' SYNC;",
    'contracts_by_deployer': "DROP TABLE IF EXISTS default.contracts_by_deployer on cluster '{cluster}' SYNC;",
    'contracts_by_factory_local': "DROP TABLE IF EXISTS default.contracts_by_factory_local on cluster '{cluster}' SYNC;",
    'contracts_by_factory': "DROP TABLE IF EXISTS default.contracts_by_factory on cluster '{cluster}' SYNC;",
    'eoa_local': "DROP TABLE IF EXISTS default.eoa_local on cluster '{cluster}' SYNC;",
    'eoa': "DROP TABLE IF EXISTS default.eoa on cluster '{cluster}' SYNC;",
    'erc20_local': "DROP TABLE IF EXISTS default.erc20_contracts_local on cluster '{cluster}' SYNC;",
    'erc20': "DROP TABLE IF EXISTS default.erc20_contracts on cluster '{cluster}' SYNC;",
    'erc721_local': "DROP TABLE IF EXISTS default.erc721_contracts_local on cluster '{cluster}' SYNC;",
    'erc721': "DROP TABLE IF EXISTS default.erc721_contracts on cluster '{cluster}' SYNC;"
}

### CREATE TABLES ###
CREATE_QUERIES = {
    'accounts_lifespan_local_v2': """
    CREATE TABLE default.accounts_lifespan_local_v2 on cluster '{cluster}' (
    address            String,
    lifespan           UInt64,
    last_access_block  UInt64,
    first_access_block UInt64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
    """,
    'accounts_lifespan_v2': """
CREATE TABLE default.accounts_lifespan_v2 on cluster '{cluster}' AS default.accounts_lifespan_local_v2
ENGINE = Distributed('{cluster}', default, accounts_lifespan_local_v2, cityHash64(address));
    """,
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
    temp_code_hash String,
    deployer String,
    factory String,
    last_access_block UInt64,
    first_access_block UInt64,
    age UInt64,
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
    'contracts_by_code_hash_local': """
CREATE TABLE default.contracts_by_code_hash_local on cluster '{cluster}' (
    code_hash String,
    count UInt64,
    sum_total_storage_slots UInt64,
    min_lifespan UInt64,
    max_lifespan UInt64,
    avg_lifespan UInt64,
    q25_lifespan UInt64,
    q50_lifespan UInt64,
    q75_lifespan UInt64,
    q90_lifespan UInt64,
    q95_lifespan UInt64,
    zero_lifespan_count UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_count UInt64,
    non_zero_lifespan_percentage Float64,
    zero_lifespan_slots UInt64,
    zero_lifespan_slots_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_slots_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) ORDER BY (code_hash);
""",
    'contracts_by_code_hash': """
CREATE TABLE default.contracts_by_code_hash on cluster '{cluster}' AS default.contracts_by_code_hash_local
ENGINE = Distributed('{cluster}', default, contracts_by_code_hash_local, cityHash64(code_hash));
    """,
    'contracts_by_deployer_local': """
CREATE TABLE default.contracts_by_deployer_local on cluster '{cluster}' (
    deployer String,
    count UInt64,
    sum_total_storage_slots UInt64,
    min_lifespan UInt64,
    max_lifespan UInt64,
    avg_lifespan UInt64,
    q25_lifespan UInt64,
    q50_lifespan UInt64,
    q75_lifespan UInt64,
    q90_lifespan UInt64,
    q95_lifespan UInt64,
    zero_lifespan_count UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_count UInt64,
    non_zero_lifespan_percentage Float64,
    zero_lifespan_slots UInt64,
    zero_lifespan_slots_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_slots_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) ORDER BY (deployer);
    """,
    'contracts_by_deployer': """
CREATE TABLE default.contracts_by_deployer on cluster '{cluster}' AS default.contracts_by_deployer_local
ENGINE = Distributed('{cluster}', default, contracts_by_deployer_local, cityHash64(deployer));
    """,
    'contracts_by_factory_local': """
CREATE TABLE default.contracts_by_factory_local on cluster '{cluster}' (
    factory String,
    count UInt64,
    sum_total_storage_slots UInt64,
    min_lifespan UInt64,
    max_lifespan UInt64,
    avg_lifespan UInt64,
    q25_lifespan UInt64,
    q50_lifespan UInt64,
    q75_lifespan UInt64,
    q90_lifespan UInt64,
    q95_lifespan UInt64,
    zero_lifespan_count UInt64,
    zero_lifespan_percentage Float64,
    non_zero_lifespan_count UInt64,
    non_zero_lifespan_percentage Float64,
    zero_lifespan_slots UInt64,
    zero_lifespan_slots_percentage Float64,
    non_zero_lifespan_slots UInt64,
    non_zero_lifespan_slots_percentage Float64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) ORDER BY (factory);
    """,
    'contracts_by_factory': """
CREATE TABLE default.contracts_by_factory on cluster '{cluster}' AS default.contracts_by_factory_local
ENGINE = Distributed('{cluster}', default, contracts_by_factory_local, cityHash64(factory));
    """,
    'eoa_local': """
CREATE TABLE default.eoa_local on cluster '{cluster}' (
    address String,
    lifespan UInt64,
    last_access_block UInt64,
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
    deployer String,
    factory String,
    lifespan UInt64,
    last_access_block UInt64,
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
    deployer String,
    factory String,
    last_access_block UInt64,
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
    'accounts_lifespan_v2': """
    INSERT INTO default.accounts_lifespan_v2
    SELECT 
        address,
        lifespan,
        last_access_block,
        first_access_block
    FROM default.accounts_lifespan_old a
    GLOBAL INNER JOIN default.reth_plain_accounts r
        ON a.address = r.address
    """,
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
    FROM default.storage_lifespan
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
        min(n_code_bytes) as n_code_bytes,
        argMax(cityHash64(code), block_number) as temp_code_hash,
        argMax(deployer, block_number) as deployer,
        argMax(factory, block_number) as factory
    FROM default.canonical_execution_contracts FINAL
    GROUP BY contract_address
    HAVING n_code_bytes > 0
),
contracts_with_lifespan AS (
    SELECT
        al.address,
        al.lifespan,
        al.last_access_block,
        al.first_access_block,
        ci.n_code_bytes,
        ci.temp_code_hash,
        ci.deployer,
        ci.factory
    FROM default.accounts_lifespan_v2 as al
    GLOBAL INNER JOIN contract_info as ci ON al.address = ci.address
)
SELECT 
    cwfa.address,
    cwfa.n_code_bytes,
    cwfa.temp_code_hash,
    cwfa.deployer,
    cwfa.factory,
    cwfa.last_access_block,
    cwfa.first_access_block,
    (22431083 - cwfa.first_access_block) as age,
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
FROM contracts_with_lifespan as cwfa
GLOBAL LEFT JOIN default.contracts_grouped as cg 
    ON cwfa.address = cg.address
""",
    'contracts_by_code_hash': """
INSERT INTO default.contracts_by_code_hash
SELECT
    temp_code_hash,
    COUNT(*) as count,
    SUM(total_storage_slots) as sum_total_storage_slots,
    MIN(lifespan) as min_lifespan,
    MAX(lifespan) as max_lifespan,
    AVG(lifespan) as avg_lifespan,
    quantile(0.25)(lifespan) as q25_lifespan,
    quantile(0.5)(lifespan) as q50_lifespan,
    quantile(0.75)(lifespan) as q75_lifespan,
    quantile(0.90)(lifespan) as q90_lifespan,
    quantile(0.95)(lifespan) as q95_lifespan,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_count,
    zero_lifespan_count * 100.0 / COUNT(*) as zero_lifespan_percentage,
    COUNT(*) - zero_lifespan_count as non_zero_lifespan_count,
    (COUNT(*) - zero_lifespan_count) * 100.0 / COUNT(*) as non_zero_lifespan_percentage,
    SUM(zero_lifespan_slots) as zero_lifespan_slots,
    zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as zero_lifespan_slots_percentage,
    SUM(non_zero_lifespan_slots) as non_zero_lifespan_slots,
    non_zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as non_zero_lifespan_slots_percentage
FROM default.contracts
GROUP BY temp_code_hash
""",
    'contracts_by_deployer': """
INSERT INTO default.contracts_by_deployer
SELECT
    deployer,
    COUNT(*) as count,
    SUM(total_storage_slots) as sum_total_storage_slots,
    MIN(lifespan) as min_lifespan,
    MAX(lifespan) as max_lifespan,
    AVG(lifespan) as avg_lifespan,
    quantile(0.25)(lifespan) as q25_lifespan,
    quantile(0.5)(lifespan) as q50_lifespan,
    quantile(0.75)(lifespan) as q75_lifespan,
    quantile(0.90)(lifespan) as q90_lifespan,
    quantile(0.95)(lifespan) as q95_lifespan,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_count,
    zero_lifespan_count * 100.0 / COUNT(*) as zero_lifespan_percentage,
    COUNT(*) - zero_lifespan_count as non_zero_lifespan_count,
    (COUNT(*) - zero_lifespan_count) * 100.0 / COUNT(*) as non_zero_lifespan_percentage,
    SUM(zero_lifespan_slots) as zero_lifespan_slots,
    zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as zero_lifespan_slots_percentage,
    SUM(non_zero_lifespan_slots) as non_zero_lifespan_slots,
    non_zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as non_zero_lifespan_slots_percentage
FROM default.contracts
GROUP BY deployer
""",
    'contracts_by_factory': """
    INSERT INTO default.contracts_by_factory
    SELECT
        factory,
        COUNT(*) as count,
        SUM(total_storage_slots) as sum_total_storage_slots,
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        AVG(lifespan) as avg_lifespan,
        quantile(0.25)(lifespan) as q25_lifespan,
        quantile(0.5)(lifespan) as q50_lifespan,
        quantile(0.75)(lifespan) as q75_lifespan,
        quantile(0.90)(lifespan) as q90_lifespan,
        quantile(0.95)(lifespan) as q95_lifespan,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_count,
        zero_lifespan_count * 100.0 / COUNT(*) as zero_lifespan_percentage,
        COUNT(*) - zero_lifespan_count as non_zero_lifespan_count,
        (COUNT(*) - zero_lifespan_count) * 100.0 / COUNT(*) as non_zero_lifespan_percentage,
        SUM(zero_lifespan_slots) as zero_lifespan_slots,
        zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as zero_lifespan_slots_percentage,
        SUM(non_zero_lifespan_slots) as non_zero_lifespan_slots,
        non_zero_lifespan_slots * 100.0 / SUM(total_storage_slots) as non_zero_lifespan_slots_percentage
    FROM default.contracts
    WHERE factory != deployer
    GROUP BY factory
    """,
    'eoa': """
INSERT INTO default.eoa
SELECT 
    al.address,
    al.lifespan,
    al.last_access_block,
    al.first_access_block
FROM default.accounts_lifespan_v2 as al
GLOBAL ANTI JOIN default.contracts as c ON al.address = c.address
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
        al.lifespan,
        al.last_access_block,
        al.first_access_block
    FROM default.accounts_lifespan_v2 as al
    GLOBAL INNER JOIN erc20_addresses as ea ON al.address = ea.address
)
SELECT 
    ewfa.address, 
    cg.deployer,
    cg.factory,
    ewfa.lifespan,
    ewfa.last_access_block,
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
FROM erc20_with_lifespan as ewfa
GLOBAL LEFT JOIN default.contracts as cg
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
        al.lifespan,
        al.last_access_block,
        al.first_access_block
    FROM default.accounts_lifespan_v2 as al
    GLOBAL INNER JOIN erc721_addresses as ea ON al.address = ea.address
)
SELECT 
    ewfa.address, 
    ewfa.lifespan, 
    cg.deployer,
    cg.factory,
    ewfa.last_access_block,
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
FROM erc721_with_lifespan as ewfa
GLOBAL LEFT JOIN default.contracts as cg 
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
    accounts_lifespan_v2_needs_processing = should_process_table("accounts_lifespan_v2", FORCE_RECREATE)
    contracts_grouped_needs_processing = should_process_table("contracts_grouped", FORCE_RECREATE)
    contracts_needs_processing = should_process_table("contracts", FORCE_RECREATE)
    contracts_by_code_hash_needs_processing = should_process_table("contracts_by_code_hash", FORCE_RECREATE)
    eoa_needs_processing = should_process_table("eoa", FORCE_RECREATE)
    erc20_needs_processing = should_process_table("erc20_contracts", FORCE_RECREATE)
    erc721_needs_processing = should_process_table("erc721_contracts", FORCE_RECREATE)
    
    # Process each table
    if accounts_lifespan_v2_needs_processing:
        process_table("accounts_lifespan_v2", "accounts_lifespan_local_v2", "accounts_lifespan_v2", 
                     INSERT_QUERIES["accounts_lifespan_v2"])
    
    if contracts_grouped_needs_processing:
        process_table("contracts_grouped", "contracts_grouped_local", "contracts_grouped", 
                     INSERT_QUERIES["contracts_grouped"])
    
    if contracts_needs_processing:
        process_table("contracts", "contracts_local", "contracts", 
                     INSERT_QUERIES["contracts"])
        
    if contracts_by_code_hash_needs_processing:
        process_table("contracts_by_code_hash", "contracts_by_code_hash_local", "contracts_by_code_hash", 
                     INSERT_QUERIES["contracts_by_code_hash"])
    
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
    
    accounts_lifespan_v2_final_count = check_table_exists_and_count("accounts_lifespan_v2")
    contracts_grouped_final_count = check_table_exists_and_count("contracts_grouped")
    contracts_final_count = check_table_exists_and_count("contracts")
    eoa_final_count = check_table_exists_and_count("eoa")
    erc20_final_count = check_table_exists_and_count("erc20_contracts")
    erc721_final_count = check_table_exists_and_count("erc721_contracts")

    print(f"Accounts Activity Span V2 table: {accounts_lifespan_v2_final_count:,} rows")
    print(f"Contracts Grouped table: {contracts_grouped_final_count:,} rows")
    print(f"Contracts table: {contracts_final_count:,} rows")
    print(f"EOA table: {eoa_final_count:,} rows")
    print(f"ERC20 table: {erc20_final_count:,} rows")
    print(f"ERC721 table: {erc721_final_count:,} rows") 

# %% DB UTILS
def run_query(query):
    """Execute a query and return results as a pandas DataFrame"""
    with ENGINE.connect() as conn:
        result = conn.execute(text(query))
        return pd.DataFrame(result.fetchall(), columns=result.keys())

def check_table_exists_and_count(table_name):
    """Check if table exists and return row count. Returns 0 if table doesn't exist."""
    try:
        # Check if table exists
        check_query = f"SELECT COUNT(*) as count FROM default.{table_name}"
        result = run_query(check_query)
        return result['count'].iloc[0]
    except Exception as e:
        print(f"Table {table_name} does not exist or error occurred: {e}")
        return 0

def should_process_table(table_name, force=False):
    """Determine if table processing should proceed based on existence and force flag."""
    if force:
        print(f"Force flag enabled - will recreate {table_name}")
        return True
    
    count = check_table_exists_and_count(table_name)
    if count > 0:
        print(f"Table {table_name} already exists with {count:,} rows - skipping")
        return False
    elif count == 0:
        print(f"Table {table_name} is empty or doesn't exist - will create/populate")
        return True 

# %% DATA ANALYSIS TOOLS
def get_contract_stats():
    """Get basic contract lifespan statistics"""
    query = """
    SELECT 
        COUNT(*) as total_contracts,
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        AVG(lifespan) as avg_lifespan,
        quantile(0.25)(lifespan) as q25_lifespan,
        quantile(0.5)(lifespan) as q50_lifespan,
        quantile(0.75)(lifespan) as q75_lifespan,
        quantile(0.90)(lifespan) as q90_lifespan,
        quantile(0.95)(lifespan) as q95_lifespan,
        quantile(0.99)(lifespan) as q99_lifespan
    FROM default.contracts
    """
    return run_query(query)

def get_eoa_stats():
    """Get basic EOA lifespan statistics"""
    query = """
    SELECT 
        COUNT(*) as total_accounts,
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        AVG(lifespan) as avg_lifespan,
        quantile(0.25)(lifespan) as q25_lifespan,
        quantile(0.5)(lifespan) as q50_lifespan,
        quantile(0.75)(lifespan) as q75_lifespan,
        quantile(0.90)(lifespan) as q90_lifespan,
        quantile(0.95)(lifespan) as q95_lifespan,
        quantile(0.99)(lifespan) as q99_lifespan
    FROM default.eoa
    """
    return run_query(query)

def get_erc20_stats():
    """Get basic ERC20 lifespan statistics"""
    query = """
    SELECT
        COUNT(*) as total_accounts,
        MIN(al.lifespan) as min_lifespan,
        MAX(al.lifespan) as max_lifespan,
        AVG(al.lifespan) as avg_lifespan,
        quantile(0.25)(al.lifespan) as q25_lifespan,
        quantile(0.5)(al.lifespan) as q50_lifespan,
        quantile(0.75)(al.lifespan) as q75_lifespan,
        quantile(0.90)(al.lifespan) as q90_lifespan,
        quantile(0.95)(al.lifespan) as q95_lifespan,
        quantile(0.99)(al.lifespan) as q99_lifespan
    FROM default.erc20_contracts as al
    """
    return run_query(query)

def get_erc721_stats():
    """Get basic ERC721 lifespan statistics"""
    query = """
    SELECT
        COUNT(*) as total_accounts,
        MIN(al.lifespan) as min_lifespan,
        MAX(al.lifespan) as max_lifespan,
        AVG(al.lifespan) as avg_lifespan,
        quantile(0.25)(al.lifespan) as q25_lifespan,
        quantile(0.5)(al.lifespan) as q50_lifespan,
        quantile(0.75)(al.lifespan) as q75_lifespan,
        quantile(0.90)(al.lifespan) as q90_lifespan,
        quantile(0.95)(al.lifespan) as q95_lifespan,
        quantile(0.99)(al.lifespan) as q99_lifespan
    FROM default.erc721_contracts as al
    """
    return run_query(query)

def get_zero_lifespan_counts(table_name, account_type):
    """Get zero lifespan counts for a specific table"""
    query = f"""
    SELECT COUNT(*) as count
    FROM default.{table_name}
    WHERE lifespan = 0
    """
    return run_query(query)

def get_distribution_data(table_name, bin_size=1000):
    """Get lifespan distribution data for plotting"""
    query = f"""
    SELECT 
        FLOOR(lifespan / {bin_size}) * {bin_size} as lifespan_bin,
        COUNT(*) as count
    FROM default.{table_name}
    GROUP BY lifespan_bin
    ORDER BY lifespan_bin
    """
    return run_query(query)

def get_comprehensive_temporal_analysis(table_name, account_type):
    """Get comprehensive temporal analysis by era for any account type - includes both basic stats and zero lifespan breakdown"""
    query = f"""
    WITH era_definitions AS (
        SELECT 
            *,
            CASE 
                WHEN first_access_block < 200000 THEN 'Genesis (0-200k)'
                WHEN first_access_block < 1150000 THEN 'Frontier Thawing (200k-1.15M)' 
                WHEN first_access_block < 1920000 THEN 'Homestead (1.15M-1.92M)'
                WHEN first_access_block < 2463000 THEN 'DAO Fork (1.92M-2.463M)'
                WHEN first_access_block < 2675000 THEN 'Tangerine Whistle (2.463M-2.675M)'
                WHEN first_access_block < 4370000 THEN 'Spurious Dragon (2.675M-4.37M)'
                WHEN first_access_block < 7280000 THEN 'Byzantine (4.37M-7.28M)'
                WHEN first_access_block < 9069000 THEN 'Constantinople (7.28M-9.069M)'
                WHEN first_access_block < 9200000 THEN 'Istanbul (9.069M-9.2M)'
                WHEN first_access_block < 12244000 THEN 'Muir Glacier (9.2M-12.24M)'
                WHEN first_access_block < 12965000 THEN 'Berlin (12.24M-12.96M)'
                WHEN first_access_block < 13773000 THEN 'London (12.96M-13.77M)'
                WHEN first_access_block < 15050000 THEN 'Arrow Glacier (13.77M-15.05M)'
                WHEN first_access_block < 15537394 THEN 'Gray Glacier (15.05M-15.53M)'
                WHEN first_access_block < 17034870 THEN 'Paris (The Merge) (15.53M-17.03M)'
                WHEN first_access_block < 19426587 THEN 'Shapella (17.03M-19.42M)'
                WHEN first_access_block < 22431084 THEN 'Dencun (19.42M-22.43M)'
                ELSE 'Invalid'
            END as creation_era,
            CASE 
                WHEN first_access_block < 200000 THEN 0
                WHEN first_access_block < 1150000 THEN 200000
                WHEN first_access_block < 1920000 THEN 1150000
                WHEN first_access_block < 2463000 THEN 1920000
                WHEN first_access_block < 2675000 THEN 2463000
                WHEN first_access_block < 4370000 THEN 2675000
                WHEN first_access_block < 7280000 THEN 4370000
                WHEN first_access_block < 9069000 THEN 7280000
                WHEN first_access_block < 9200000 THEN 9069000
                WHEN first_access_block < 12244000 THEN 9200000
                WHEN first_access_block < 12965000 THEN 12244000
                WHEN first_access_block < 13773000 THEN 12965000
                WHEN first_access_block < 15050000 THEN 13773000
                WHEN first_access_block < 15537394 THEN 15050000
                WHEN first_access_block < 17034870 THEN 15537394
                WHEN first_access_block < 19426587 THEN 17034870
                WHEN first_access_block < 22431084 THEN 19426587
                ELSE -1
            END as block_start,
            CASE 
                WHEN first_access_block < 200000 THEN 199999
                WHEN first_access_block < 1150000 THEN 1149999
                WHEN first_access_block < 1920000 THEN 1919999
                WHEN first_access_block < 2463000 THEN 2462999
                WHEN first_access_block < 2675000 THEN 2674999
                WHEN first_access_block < 4370000 THEN 4369999
                WHEN first_access_block < 7280000 THEN 7279999
                WHEN first_access_block < 9069000 THEN 9068999
                WHEN first_access_block < 9200000 THEN 9199999
                WHEN first_access_block < 12244000 THEN 12243999
                WHEN first_access_block < 12965000 THEN 12964999
                WHEN first_access_block < 13773000 THEN 13772999
                WHEN first_access_block < 15050000 THEN 15049999
                WHEN first_access_block < 15537394 THEN 15537393
                WHEN first_access_block < 17034870 THEN 17034869
                WHEN first_access_block < 19426587 THEN 19426586
                WHEN first_access_block < 22431084 THEN 22431083
                ELSE -1
            END as block_end
        FROM default.{table_name}
    )
    SELECT 
        creation_era,
        block_start,
        block_end,
        (block_end - block_start + 1) as block_range,
        -- Basic account metrics
        COUNT(*) as account_count,
        COUNT(*) as total_{account_type},  -- Alias for backward compatibility
        COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
        -- Activity Span distribution metrics (all accounts)
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        quantile(0.25)(lifespan) as p25_lifespan,
        quantile(0.5)(lifespan) as p50_lifespan,
        quantile(0.75)(lifespan) as p75_lifespan,
        quantile(0.90)(lifespan) as p90_lifespan,
        -- Zero vs non-zero lifespan breakdown
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_{account_type},
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) / (block_end - block_start + 1) as zero_lifespan_accounts_per_block,
        COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as non_zero_lifespan_{account_type},
        (COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END)) / (block_end - block_start + 1) as non_zero_lifespan_accounts_per_block,
        -- Non-zero lifespan specific metrics
        AVG(CASE WHEN lifespan > 0 THEN lifespan ELSE NULL END) as avg_non_zero_lifespan,
        quantile(0.5)(CASE WHEN lifespan > 0 THEN lifespan ELSE NULL END) as median_non_zero_lifespan
    FROM era_definitions
    GROUP BY creation_era, block_start, block_end
    ORDER BY 
        CASE 
            WHEN creation_era = 'Genesis (0-200k)' THEN 1
            WHEN creation_era = 'Frontier Thawing (200k-1.15M)' THEN 2
            WHEN creation_era = 'Homestead (1.15M-1.92M)' THEN 3
            WHEN creation_era = 'DAO Fork (1.92M-2.463M)' THEN 4
            WHEN creation_era = 'Tangerine Whistle (2.463M-2.675M)' THEN 5
            WHEN creation_era = 'Spurious Dragon (2.675M-4.37M)' THEN 6
            WHEN creation_era = 'Byzantine (4.37M-7.28M)' THEN 7
            WHEN creation_era = 'Constantinople (7.28M-9.069M)' THEN 8
            WHEN creation_era = 'Istanbul (9.069M-9.2M)' THEN 9
            WHEN creation_era = 'Muir Glacier (9.2M-12.24M)' THEN 10
            WHEN creation_era = 'Berlin (12.24M-12.96M)' THEN 11
            WHEN creation_era = 'London (12.96M-13.77M)' THEN 12
            WHEN creation_era = 'Arrow Glacier (13.77M-15.05M)' THEN 13
            WHEN creation_era = 'Gray Glacier (15.05M-15.53M)' THEN 14
            WHEN creation_era = 'Paris (The Merge) (15.53M-17.03M)' THEN 15
            WHEN creation_era = 'Shapella (17.03M-19.42M)' THEN 16
            WHEN creation_era = 'Dencun (19.42M-22.43M)' THEN 17
            ELSE 18
        END
    """
    return run_query(query)

# Backward compatibility functions
def get_temporal_analysis(table_name, account_type):
    """Get temporal analysis by era for any account type (backward compatibility wrapper)"""
    return get_comprehensive_temporal_analysis(table_name, account_type)

def get_zero_lifespan_timeline_analysis(table_name, account_type):
    """Get zero lifespan analysis by timeline for any account type (backward compatibility wrapper)"""
    return get_comprehensive_temporal_analysis(table_name, account_type)

def get_contract_size_analysis():
    """Get contract lifespan analysis by size category"""
    query = """
    SELECT 
        CASE 
            WHEN n_code_bytes <= 1023 THEN 'Tiny (<1KiB)'
            WHEN n_code_bytes <= 5119 THEN 'Small (1-5KiB)'  
            WHEN n_code_bytes <= 10239 THEN 'Medium (5-10KiB)'
            WHEN n_code_bytes <= 20479 THEN 'Large (10-20KiB)'
            ELSE 'Very Large (20-24KiB)'
        END as size_category,
        COUNT(*) as contract_count,
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        AVG(lifespan) as avg_lifespan,
        quantile(0.25)(lifespan) as q25_lifespan,
        quantile(0.5)(lifespan) as median_lifespan,
        quantile(0.75)(lifespan) as q75_lifespan,
        quantile(0.90)(lifespan) as q90_lifespan,
        quantile(0.95)(lifespan) as q95_lifespan,
        quantile(0.99)(lifespan) as q99_lifespan,
        quantile(0.5)(age) as q50_age,
        MIN(n_code_bytes) as min_code_size,
        MAX(n_code_bytes) as max_code_size,
        -- Calculate percentage of contracts with lifespan = 0 for each category
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_count,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage,
        SUM(CASE WHEN lifespan > 0 THEN 1 ELSE 0 END) as non_zero_lifespan_count,
        SUM(CASE WHEN lifespan > 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as non_zero_lifespan_percentage
    FROM default.contracts
    GROUP BY size_category
    ORDER BY 
        CASE 
            WHEN size_category = 'Tiny (<1KiB)' THEN 1
            WHEN size_category = 'Small (1-5KiB)' THEN 2
            WHEN size_category = 'Medium (5-10KiB)' THEN 3
            WHEN size_category = 'Large (10-20KiB)' THEN 4
            WHEN size_category = 'Very Large (20-24KiB)' THEN 5
            ELSE 6
        END
    """
    return run_query(query)

def get_storage_stats():
    """Get storage slot lifespan statistics"""
    query = """
    SELECT 
        COUNT(*) as total_storage_slots,
        MIN(lifespan) as min_lifespan,
        MAX(lifespan) as max_lifespan,
        AVG(lifespan) as avg_lifespan,
        median(lifespan) as median_lifespan,
        quantile(0.25)(lifespan) as q25_lifespan,
        quantile(0.75)(lifespan) as q75_lifespan,
        quantile(0.90)(lifespan) as q90_lifespan,
        quantile(0.95)(lifespan) as q95_lifespan,
        quantile(0.99)(lifespan) as q99_lifespan
    FROM default.storage_lifespan
    """
    return run_query(query)

def get_storage_zero_lifespan_stats():
    """Get number of storage slots with lifespan == 0"""
    query = """
    SELECT sum(zero_lifespan_slots) as count
    FROM default.contracts
    """
    return run_query(query)

def get_contracts_storage_usage():
    """Get the number of contracts with and without storage slots"""
    query = """
    SELECT 
        COUNT(*) as count,
        SUM(CASE WHEN total_storage_slots > 0 THEN 1 ELSE 0 END) as contracts_with_storage_slots,
        SUM(CASE WHEN total_storage_slots = 0 THEN 1 ELSE 0 END) as contracts_without_storage_slots
    FROM default.contracts
    """
    return run_query(query)

def get_token_contracts_data():
    """Get ERC20 and ERC721 contract data for comparison"""
    erc20_query = "SELECT * FROM default.erc20_contracts"
    erc721_query = "SELECT * FROM default.erc721_contracts"
    
    erc20_df = run_query(erc20_query)
    erc721_df = run_query(erc721_query)
    
    # Add token type column
    erc20_df['token_type'] = 'ERC20'
    erc721_df['token_type'] = 'ERC721'
    
    # Combine the dataframes
    combined_df = pd.concat([erc20_df, erc721_df], ignore_index=True)
    
    return combined_df

def test_connection():
    """Test database connection"""
    test_query = "SELECT max(block_number) FROM canonical_execution_nonce_reads;"
    return run_query(test_query) 


# %% VISUALIZATION TOOLS
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import warnings

warnings.filterwarnings('ignore')

# Standardized color palette
STANDARD_COLORS = [
    '#36364C',  # Dark blue-gray
    '#F9EC7B',  # Yellow
    '#54BC7A',  # Green
    '#0DAFD2',  # Light blue
    '#667BBC',  # Blue
    '#9E69AC',  # Purple
    '#F58B77'   # Orange-red
]

# Set style for better visualizations
plt.style.use('default')
sns.set_palette(STANDARD_COLORS)
plt.rcParams['figure.figsize'] = (12, 8)
plt.rcParams['axes.prop_cycle'] = plt.cycler(color=STANDARD_COLORS)

def plot_distribution_histogram(data_df, title, account_type, color=None):
    """Create a histogram for lifespan distribution"""
    if color is None:
        color = STANDARD_COLORS[0]
    plt.figure(figsize=(14, 8))
    plt.bar(data_df['lifespan_bin'], data_df['count'], 
            width=900, alpha=0.8, edgecolor=color, color=color)
    
    plt.ylabel('Count (log scale)', fontsize=12)
    plt.xlabel('Activity Span (blocks)', fontsize=12)
    plt.title(title, fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3)
    
    # Add summary statistics as text
    total_accounts = data_df['count'].sum()
    plt.text(0.02, 0.98, f'Total {account_type}: {total_accounts:,}', 
             transform=plt.gca().transAxes, fontsize=12, 
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def create_boxplot_from_quantiles(df, title="Accounts Activity Span by Ethereum Network Upgrades"):
    """Create boxplot using pre-calculated quantiles"""
    plt.figure(figsize=(16, 10))
    
    # Prepare data for boxplot
    era_names = df['creation_era'].tolist()
    
    # Create box plot data structure
    boxplot_data = []
    theoretical_max_lifespans = []
    
    for idx, row in df.iterrows():
        # Create a simulated distribution based on quantiles
        min_val = row['min_lifespan']
        q25 = row['p25_lifespan'] 
        median = row['p50_lifespan']
        q75 = row['p75_lifespan']
        q90 = row['p90_lifespan']
        max_val = row['max_lifespan']
        
        # Calculate theoretical maximum lifespan
        theoretical_max = CURRENT_MAX_BLOCK - row['block_start']
        theoretical_max_lifespans.append(theoretical_max)
        
        # Create artificial data points that represent the distribution
        artificial_data = [
            min_val,
            q25, q25, q25,  # More points at Q25
            median, median, median, median, median,  # Most points at median
            q75, q75, q75,  # More points at Q75
            q90, q90,  # Some points at Q90
            max_val
        ]
        
        boxplot_data.append(artificial_data)
    
    # Create the boxplot
    bp = plt.boxplot(boxplot_data, labels=era_names, patch_artist=True)
    
    # Customize the boxplot
    for patch in bp['boxes']:
        patch.set_facecolor(STANDARD_COLORS[4])  # Blue
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color=STANDARD_COLORS[0])  # Dark blue-gray
    
    # Add theoretical maximum lifespan as points only (no lines, but with legend)
    x_positions = range(1, len(era_names) + 1)
    plt.scatter(x_positions, theoretical_max_lifespans, color=STANDARD_COLORS[6], s=20, alpha=0.8, 
                zorder=5, label='Max Possible Activity Span')
    
    plt.ylabel('Activity Span (blocks)', fontsize=12)
    plt.xlabel('Timeline', fontsize=12)
    plt.title(title, fontsize=14, fontweight='bold')
    plt.xticks(rotation=45)
    plt.grid(True, alpha=0.3)
    plt.legend()
    
    plt.tight_layout()
    plt.show()

def plot_accounts_per_block_comparison(contracts_df, eoa_df):
    """Create a bar chart comparison of accounts per block"""
    plt.figure(figsize=(16, 10))
    
    # Set up the bar positions
    eras = contracts_df['creation_era'].tolist()
    x_pos = np.arange(len(eras))
    width = 0.35
    
    # Extract accounts_per_block data
    contracts_accounts_per_block = contracts_df['accounts_per_block'].tolist()
    eoa_accounts_per_block = eoa_df['accounts_per_block'].tolist()
    
    # Create the bars
    bars1 = plt.bar(x_pos - width/2, contracts_accounts_per_block, width, 
                    label='Contracts', color=STANDARD_COLORS[6], alpha=0.8)  # Orange-red
    bars2 = plt.bar(x_pos + width/2, eoa_accounts_per_block, width,
                    label='EOAs', color=STANDARD_COLORS[4], alpha=0.8)  # Blue
    
    # Customize the chart
    plt.xlabel('Ethereum Network Upgrade Eras', fontsize=12)
    plt.ylabel('New accounts seen per block', fontsize=12)
    plt.title('New Accounts Seen per Block: Contracts vs EOAs by Timeline', fontsize=14, fontweight='bold')
    plt.xticks(x_pos, eras, rotation=45, ha='right')
    plt.legend()
    plt.grid(True, alpha=0.3)
    
    # Add value labels on bars
    def add_value_labels(bars):
        for bar in bars:
            height = bar.get_height()
            plt.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                    f'{height:.3f}', ha='center', va='bottom', fontsize=8)
    
    add_value_labels(bars1)
    add_value_labels(bars2)
    
    plt.tight_layout()
    plt.show()

def plot_zero_lifespan_timeline(timeline_df, account_type):
    """Plot zero lifespan analysis by timeline"""
    fig, ax1 = plt.subplots(figsize=(16, 10))
    
    # Prepare data
    eras = timeline_df['creation_era'].tolist()
    zero_percentages = timeline_df['zero_lifespan_percentage'].tolist()
    accounts_per_block = timeline_df['accounts_per_block'].tolist()
    
    # Use the pre-calculated per-block metrics from the query
    zero_per_block = timeline_df['zero_lifespan_accounts_per_block'].tolist()
    non_zero_per_block = timeline_df['non_zero_lifespan_accounts_per_block'].tolist()
    
    # Set up positions and width for bars
    x_pos = np.arange(len(eras))
    width = 0.6
    
    # Create the stacked bars (accounts per block)
    bars_zero = ax1.bar(x_pos, zero_per_block, width, 
                       label=f'Zero Activity Span {account_type} per Block', color=STANDARD_COLORS[6], alpha=0.8)  # Orange-red
    bars_non_zero = ax1.bar(x_pos, non_zero_per_block, width, 
                           bottom=zero_per_block, label=f'Non-Zero Activity Span {account_type} per Block', 
                           color=STANDARD_COLORS[4], alpha=0.8)  # Blue
    
    # Customize the primary y-axis (accounts per block)
    ax1.set_xlabel('Timeline', fontsize=12)
    ax1.set_ylabel(f'{account_type} per Block', fontsize=12, color='black')
    ax1.set_xticks(x_pos)
    ax1.set_xticklabels(eras, rotation=45, ha='right')
    ax1.tick_params(axis='y', labelcolor='black')
    ax1.grid(True, alpha=0.3, axis='y')
    
    # Add percentage labels inside zero lifespan bars (if bar is large enough)
    max_total_per_block = max(accounts_per_block)
    
    for i, (zero_pb, pct) in enumerate(zip(zero_per_block, zero_percentages)):
        # Only add percentage label if the zero bar is tall enough (at least 3% of max height)
        if zero_pb > max_total_per_block * 0.03:
            ax1.text(i, zero_pb/2, f'{pct:.1f}%', 
                    ha='center', va='center', fontsize=9, color='white', fontweight='bold')
    
    # Add total accounts per block labels above bars
    for i, total_pb in enumerate(accounts_per_block):
        ax1.text(i, total_pb + max_total_per_block * 0.01, f'{total_pb:.3f}', 
                 ha='center', va='bottom', fontsize=10, fontweight='bold')
    
    # Title and legend
    plt.title(f'Zero Activity Span {account_type} per Block by Timeline', 
              fontsize=14, fontweight='bold', pad=20)
    ax1.legend(loc='upper left')
    
    plt.tight_layout()
    plt.show()

def plot_contract_size_stacked_bar(size_df):
    """Create stacked bar chart for contract size analysis"""
    fig, ax = plt.subplots(figsize=(14, 10))
    
    # Prepare data
    categories = size_df['size_category'].tolist()
    zero_counts = size_df['zero_lifespan_count'].tolist()
    non_zero_counts = (size_df['contract_count'] - size_df['zero_lifespan_count']).tolist()
    zero_percentages = size_df['zero_lifespan_percentage'].tolist()
    total_counts = size_df['contract_count'].tolist()
    
    # Set up positions and width for bars
    x_pos = np.arange(len(categories))
    width = 0.6
    
    # Create the stacked bars
    bars_zero = ax.bar(x_pos, zero_counts, width, 
                       label='Zero Activity Span Contracts', color=STANDARD_COLORS[6])  # Orange-red
    bars_non_zero = ax.bar(x_pos, non_zero_counts, width, 
                           bottom=zero_counts, label='Non-Zero Activity Span Contracts', 
                           color=STANDARD_COLORS[4])  # Blue
    
    # Customize the chart
    ax.set_xlabel('Contract Size Category', fontsize=14)
    ax.set_ylabel('Contract Count', fontsize=14)
    ax.set_title('Contract Count by Size Category', 
                 fontsize=16, fontweight='bold', pad=20)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(categories, rotation=45, ha='right', fontsize=12)
    ax.tick_params(axis='y', labelsize=12)
    
    # Calculate non-zero percentages
    non_zero_percentages = [(1 - zero_pct/100) * 100 for zero_pct in zero_percentages]
    max_total = max(total_counts)
    
    for i, (zero_count, non_zero_count, zero_pct, non_zero_pct, total_count, category) in enumerate(
        zip(zero_counts, non_zero_counts, zero_percentages, non_zero_percentages, total_counts, categories)):
        
        # Add percentage labels for zero activity span contracts (except Very Large)
        if category != 'Very Large (20-24KiB)' and zero_count > 0:
            # Position label in the center of the zero activity span bar
            y_pos = zero_count / 2
            ax.text(i, y_pos, f'{zero_pct:.1f}%', 
                    ha='center', va='center', fontsize=11, color='white', fontweight='bold')
        
        # Add percentage labels for non-zero activity span contracts
        if non_zero_count > 0:
            # Position label in the center of the non-zero activity span bar
            y_pos = zero_count + (non_zero_count / 2)
            ax.text(i, y_pos, f'{non_zero_pct:.1f}%', 
                    ha='center', va='center', fontsize=11, color='white', fontweight='bold')
    
    # Add total count labels above bars with better positioning for log scale
    for i, total_count in enumerate(total_counts):
        # Use multiplicative offset for log scale
        y_offset = total_count * 1.05
        ax.text(i, y_offset, f'{total_count:,}', 
                ha='center', va='bottom', fontsize=11, fontweight='bold')
    
    # Add legend
    ax.legend(loc='upper right', fontsize=12)
    
    plt.tight_layout()
    plt.show()

def plot_storage_usage_donut_chart(storage_usage_df):
    """Create donut chart showing contracts with vs without storage slots"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    # Data for donut chart
    with_storage = storage_usage_df['contracts_with_storage_slots'].values[0]
    without_storage = storage_usage_df['contracts_without_storage_slots'].values[0]
    
    storage_counts = [with_storage, without_storage]
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]  # Blue, Orange-red
    labels = ['Stateful', 'Stateless']
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(storage_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, storage_counts, labels))
    
    for i, (wedge, count, label) in enumerate(labels_data):
        percentage = count / sum(storage_counts) * 100
        angle = (wedge.theta1 + wedge.theta2) / 2
        x = np.cos(np.radians(angle))
        y = np.sin(np.radians(angle))
        
        # Arrow and label
        ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                    arrowprops=dict(arrowstyle='-', color='black', lw=1))
        label_text = f'$\\bf{{{label.replace("_", " ")}}}$\n{int(count):,} ({percentage:.1f}%)'
        ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Contract Distribution by Slots Usage', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_contracts = sum(storage_counts)
    ax.text(2.3, 1.8, f'Total: {total_contracts:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_token_storage_boxplot(combined_tokens_df):
    """Create boxplot for total_storage_slots by token type"""
    # Filter out contracts with null total_storage_slots for the boxplot
    combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
    
    plt.figure(figsize=(12, 8))
    
    # Prepare data for boxplot
    erc20_storage = combined_tokens_filtered[combined_tokens_filtered['token_type'] == 'ERC20']['total_storage_slots']
    erc721_storage = combined_tokens_filtered[combined_tokens_filtered['token_type'] == 'ERC721']['total_storage_slots']
    
    # Create boxplot
    box_data = [erc20_storage, erc721_storage]
    labels = ['ERC20', 'ERC721']
    
    bp = plt.boxplot(box_data, labels=labels, patch_artist=True, showfliers=True)
    
    # Customize the boxplot
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]  # Blue, Orange-red
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color=STANDARD_COLORS[0])
    
    plt.ylabel('Total Storage Slots (log scale)', fontsize=12)
    plt.xlabel('Token Type', fontsize=12)
    plt.title('Distribution of Storage Slots: ERC20 vs ERC721 Contracts', fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3, axis='y')
    
    # Add summary statistics as text
    stats_text = f"ERC20: n={len(erc20_storage):,}, median={erc20_storage.median():.0f}\n"
    stats_text += f"ERC721: n={len(erc721_storage):,}, median={erc721_storage.median():.0f}"
    
    plt.text(0.02, 0.98, stats_text, transform=plt.gca().transAxes, fontsize=10,
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def plot_token_slot_lifespan_boxplot(combined_tokens_df):
    """Create boxplot for median slot lifespan (q50_slot_lifespan) by token type"""
    plt.figure(figsize=(12, 8))
    
    # Filter out contracts with null q50_slot_lifespan for the boxplot
    combined_tokens_q50_filtered = combined_tokens_df.dropna(subset=['q50_slot_lifespan'])
    
    # Prepare data for boxplot
    erc20_q50_lifespan = combined_tokens_q50_filtered[combined_tokens_q50_filtered['token_type'] == 'ERC20']['q50_slot_lifespan']
    erc721_q50_lifespan = combined_tokens_q50_filtered[combined_tokens_q50_filtered['token_type'] == 'ERC721']['q50_slot_lifespan']
    
    # Create boxplot
    box_data = [erc20_q50_lifespan, erc721_q50_lifespan]
    labels = ['ERC20', 'ERC721']
    
    bp = plt.boxplot(box_data, labels=labels, patch_artist=True, showfliers=True)
    
    # Customize the boxplot
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]  # Blue, Orange-red
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color=STANDARD_COLORS[0])
    
    plt.ylabel('Median Slot Activity Span (blocks, log scale)', fontsize=12)
    plt.xlabel('Token Type', fontsize=12)
    plt.title('Distribution of Median Storage Slot Activity Span: ERC20 vs ERC721 Contracts', fontsize=14, fontweight='bold')
    plt.yscale('log')
    plt.grid(True, alpha=0.3, axis='y')
    
    # Add summary statistics as text
    stats_text = f"ERC20: n={len(erc20_q50_lifespan):,}, median={erc20_q50_lifespan.median():.0f}\n"
    stats_text += f"ERC721: n={len(erc721_q50_lifespan):,}, median={erc721_q50_lifespan.median():.0f}"
    
    plt.text(0.02, 0.98, stats_text, transform=plt.gca().transAxes, fontsize=10,
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()

def print_summary_statistics(contracts_df, eoa_df):
    """Print summary statistics for temporal analysis"""
    print("\n=== Summary Statistics ===")
    print(f"Total Contract Accounts: {contracts_df['account_count'].sum():,}")
    print(f"Total EOA Accounts: {eoa_df['account_count'].sum():,}")
    print(f"Average Contracts per Block (overall): {contracts_df['accounts_per_block'].mean():.6f}")
    print(f"Average EOAs per Block (overall): {eoa_df['accounts_per_block'].mean():.6f}")
    
    # Show top 5 eras by activity
    print(f"\nTop 5 Eras by Contract Creation Rate:")
    top_contract_eras = contracts_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
    for _, row in top_contract_eras.iterrows():
        print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} contracts/block")
    
    print(f"\nTop 5 Eras by EOA Creation Rate:")
    top_eoa_eras = eoa_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
    for _, row in top_eoa_eras.iterrows():
        print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} EOAs/block")

def print_token_storage_statistics(combined_tokens_df):
    """Print detailed statistics for token contract storage"""
    combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
    
    print("\n=== Storage Slot Statistics by Token Type ===")
    
    for token_type in ['ERC20', 'ERC721']:
        data = combined_tokens_filtered[combined_tokens_filtered['token_type'] == token_type]['total_storage_slots']
        
        print(f"\n{token_type} Contracts:")
        print(f"  Count: {len(data):,}")
        print(f"  Mean: {data.mean():.2f}")
        print(f"  Median: {data.median():.0f}")
        print(f"  Min: {data.min():.0f}")
        print(f"  Max: {data.max():.0f}")
        print(f"  Q25: {data.quantile(0.25):.0f}")
        print(f"  Q75: {data.quantile(0.75):.0f}")
        print(f"  Std: {data.std():.2f}")

def print_storage_usage_summary(storage_usage_df):
    """Print contract storage usage summary"""
    total_contracts = storage_usage_df['count'].values[0]
    with_storage = storage_usage_df['contracts_with_storage_slots'].values[0]
    without_storage = storage_usage_df['contracts_without_storage_slots'].values[0]
    
    print(f"\n=== Contract Storage Usage Summary ===")
    print(f"Total Contracts: {total_contracts:,}")
    print(f"Contracts with Storage: {with_storage:,} ({with_storage/total_contracts*100:.2f}%)")
    print(f"Contracts without Storage: {without_storage:,} ({without_storage/total_contracts*100:.2f}%)") 

#%%
# ----------------------------------------------
# ----------------MAIN EXECUTION----------------
# ----------------------------------------------
# %% Test database connection
print("\n=== Testing Database Connection ===")
try:
    test_result = test_connection()
    print(f"✓ Database connection successful. Max block: {test_result['max(block_number)'].iloc[0]:,}")
except Exception as e:
    print(f"✗ Database connection failed: {e}")
    exit(1)

# %% ###### START: SETUP ALL REQUIRED TABLES ######
print("\n=== Setting Up Tables ===")
setup_all_tables() # TODO: When recreating all the tables, because of replicas, we have to find a way to make sure the background insertions are done before proceeding with the next table

# %% ###### 1. ACCOUNT LIFESPANS ANALYSIS ######
print("\n" + "="*50)
print("1. ACCOUNT LIFESPANS ANALYSIS")
print("="*50)

# Get basic statistics
print("\n=== Basic Statistics ===")
contracts_stats_df = get_contract_stats()
print("Contract Activity Span Statistics:")
print(contracts_stats_df)

eoa_stats_df = get_eoa_stats()
print("\nEOA Account Activity Span Statistics:")
print(eoa_stats_df)

erc20_stats_df = get_erc20_stats()
print("\nERC20 Account Activity Span Statistics:")
print(erc20_stats_df)

erc721_stats_df = get_erc721_stats()
print("\nERC721 Account Activity Span Statistics:")
print(erc721_stats_df)

# %% Analyze zero lifespan accounts
print("\n=== Zero Activity Span Analysis ===")

# Contracts
contracts_zero_df = get_zero_lifespan_counts("contracts", "contracts")
total_contracts = contracts_stats_df['total_contracts'].values[0]
zero_contracts = contracts_zero_df['count'].values[0]
print(f"Contracts with lifespan == 0: {zero_contracts:,} ({zero_contracts/total_contracts*100:.2f}%)")

# EOAs  
eoa_zero_df = get_zero_lifespan_counts("eoa", "eoa")
total_eoa = eoa_stats_df['total_accounts'].values[0]
zero_eoa = eoa_zero_df['count'].values[0]
print(f"EOAs with lifespan == 0: {zero_eoa:,} ({zero_eoa/total_eoa*100:.2f}%)")

# %% Get and plot distribution data
print("\n=== Creating Distribution Plots ===")

# EOA Distribution
eoa_dist_df = get_distribution_data("eoa")
plot_distribution_histogram(eoa_dist_df, "EOA Account Activity Span Distribution", "EOA Accounts", STANDARD_COLORS[4])

# Contract Distribution
contract_dist_df = get_distribution_data("contracts")
plot_distribution_histogram(contract_dist_df, "Contract Account Activity Span Distribution", "Contract Accounts", STANDARD_COLORS[6])

# %% Temporal analysis by era
print("\n=== Temporal Analysis by Network Upgrade Eras ===")

temporal_contracts_df = get_temporal_analysis("contracts", "contracts")
print("Contract Activity Span Evolution by Era:")
print(temporal_contracts_df.head(20))

temporal_eoa_df = get_temporal_analysis("eoa", "eoa")
print("\nEOA Activity Span Evolution by Era:")
print(temporal_eoa_df.head(20))

temporal_erc20_df = get_temporal_analysis("erc20_contracts", "erc20")
print("\nERC20 Activity Span Evolution by Era:")
print(temporal_erc20_df.head(20))

temporal_erc721_df = get_temporal_analysis("erc721_contracts", "erc721")
print("\nERC721 Activity Span Evolution by Era:")
print(temporal_erc721_df.head(20))

# %% Create temporal boxplots
print("\n=== Creating Temporal Boxplots ===")

create_boxplot_from_quantiles(temporal_contracts_df, "Contract Activity Span by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_eoa_df, "EOA Activity Span by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc20_df, "ERC20 Activity Span by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc721_df, "ERC721 Activity Span by Ethereum Network Upgrades")

# %% Accounts per block comparison
print("\n=== Creating Accounts per Block Comparison ===")

plot_accounts_per_block_comparison(temporal_contracts_df, temporal_eoa_df)
print_summary_statistics(temporal_contracts_df, temporal_eoa_df)

# %% Plot zero lifespan timelines
print("\n=== Creating Zero Activity Span Timeline Plots ===")

plot_zero_lifespan_timeline(temporal_contracts_df, "Contracts")
plot_zero_lifespan_timeline(temporal_eoa_df, "EOAs")

# %% Account Distribution by Activity Span Category
print("\n=== Creating Account Distribution by Activity Span Category ===")

def get_account_lifespan_distribution(account_type):
    """Get account distribution by lifespan category using SQL queries"""
    # Define yearly blocks and categorization logic
    blocks_per_year = 2628700
    
    if account_type == "Contract":
        table_name = "default.contracts"
    elif account_type == "EOA":
        table_name = "default.eoa"
    elif account_type == "ERC20":
        table_name = "default.erc20_contracts"
    elif account_type == "ERC721":
        table_name = "default.erc721_contracts"
    else:
        raise ValueError(f"Unknown account type: {account_type}")
    
    query = f"""
    SELECT
        CASE
            WHEN lifespan = 0 THEN '00 - Zero Activity Span'
            WHEN lifespan <= {blocks_per_year} THEN '01 - Up to 1 Year'
            WHEN lifespan <= {2 * blocks_per_year} THEN '02 - 1 to 2 Years'
            WHEN lifespan <= {3 * blocks_per_year} THEN '03 - 2 to 3 Years'
            WHEN lifespan <= {4 * blocks_per_year} THEN '04 - 3 to 4 Years'
            WHEN lifespan <= {5 * blocks_per_year} THEN '05 - 4 to 5 Years'
            WHEN lifespan <= {6 * blocks_per_year} THEN '06 - 5 to 6 Years'
            WHEN lifespan <= {7 * blocks_per_year} THEN '07 - 6 to 7 Years'
            WHEN lifespan <= {8 * blocks_per_year} THEN '08 - 7 to 8 Years'
            ELSE '09 - Over 8 Years'
        END as lifecycle_category,
        COUNT(*) as count
    FROM {table_name}
    GROUP BY lifecycle_category
    ORDER BY lifecycle_category
    """
    
    result_df = run_query(query)
    result_df['account_type'] = account_type
    return result_df

def plot_single_account_lifespan_distribution(account_type):
    """Plot account distribution by lifespan category for a single account type"""
    print(f"Processing {account_type}...")
    
    try:
        account_data = get_account_lifespan_distribution(account_type)
    except Exception as e:
        print(f"Error processing {account_type}: {e}")
        return
    
    if len(account_data) == 0:
        print(f"No data available for {account_type}")
        return
    
    # Sort by category for consistent ordering
    account_data = account_data.sort_values('lifecycle_category')
    
    # Create the plot
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Define colors based on lifespan categories
    def get_category_color(category):
        category_label = category.split(' - ')[1] if ' - ' in category else category
        if 'Zero Activity Span' in category_label:
            return STANDARD_COLORS[1]  # Blue for Zero Activity Span
        elif 'Up to 1 Year' in category_label:
            return STANDARD_COLORS[6]  # Orange-red for Up to 1 Year
        else:
            # Use other colors from palette for remaining categories
            standard_colors_cycle = STANDARD_COLORS * 2
            # Map based on index, skipping the first two colors already used
            remaining_colors = [STANDARD_COLORS[0], STANDARD_COLORS[4], STANDARD_COLORS[2], 
                               STANDARD_COLORS[3], STANDARD_COLORS[5]]
            return remaining_colors[hash(category_label) % len(remaining_colors)]
    
    # Create horizontal bar chart
    bar_colors = [get_category_color(cat) for cat in account_data['lifecycle_category']]
    bars = ax.barh(range(len(account_data)), account_data['count'], color=bar_colors)
    
    # Set labels
    ax.set_yticks(range(len(account_data)))
    ax.set_yticklabels([cat.split(' - ')[1] for cat in account_data['lifecycle_category']], 
                      fontsize=10)
    ax.set_xlabel('Number of Accounts', fontsize=12)
    
    # Add total count in title
    total_accounts = account_data['count'].sum()
    ax.set_title(f'{account_type} Distribution by Activity Span (Total: {total_accounts:,})', 
                fontsize=14, fontweight='bold')
    
    # Add value labels on bars
    max_width = max(account_data['count'])
    for bar in bars:
        width = bar.get_width()
        # For very large bars, put label inside; for smaller bars, outside
        if width > max_width * 0.6:  # Large bars - label inside
            label_x = width * 0.98
            ha = 'right'
        else:  # Small bars - label outside
            label_x = width + max_width * 0.01
            ha = 'left'
        
        ax.text(label_x, bar.get_y() + bar.get_height()/2.,
               f'{int(width):,}', ha=ha, va='center', fontsize=9, 
               color='black', fontweight='bold')
    
    # Adjust x-axis limits to ensure all labels fit
    ax.set_xlim(0, max_width * 1.15)
    
    plt.tight_layout()
    plt.show()
    
    # Print summary for this account type
    zero_lifespan = account_data[account_data['lifecycle_category'] == '00 - Zero Activity Span']['count'].sum()
    old_accounts = account_data[account_data['lifecycle_category'].str.startswith(('07', '08', '09'))]['count'].sum()
    
    print(f"\n{account_type} Summary:")
    print(f"  Total accounts: {total_accounts:,}")
    print(f"  Zero lifespan: {zero_lifespan:,} ({zero_lifespan/total_accounts*100:.1f}%)")
    print(f"  6+ years old: {old_accounts:,} ({old_accounts/total_accounts*100:.1f}%)")

def plot_account_lifespan_distribution():
    """Plot account distribution by lifespan category for different account types"""
    print("Creating separate plots for each account type...")
    
    account_types = ["Contract", "EOA", "ERC20", "ERC721"]
    
    for account_type in account_types:
        plot_single_account_lifespan_distribution(account_type)

# Execute the analysis
plot_account_lifespan_distribution()

# %% Code Hash Analysis
print("\n" + "="*50)
print("CODE HASH ANALYSIS")
print("="*50)

# Load contracts by code hash into a dataframe
print("\n=== Loading Code Hash Data ===")
contracts_by_code_hash_df = run_query("SELECT * FROM default.contracts_by_code_hash")
print(f"Loaded {len(contracts_by_code_hash_df):,} unique code hashes")

# Add slots_per_contract column
contracts_by_code_hash_df['slots_per_contract'] = contracts_by_code_hash_df['sum_total_storage_slots'] / contracts_by_code_hash_df['count']

print("\n=== Code Hash Statistics ===")
total_hashes = len(contracts_by_code_hash_df)
total_contracts = contracts_by_code_hash_df['count'].sum()
avg_contracts_per_hash = contracts_by_code_hash_df['count'].mean()
print(f"Unique code hashes: {total_hashes:,}")
print(f"Total contracts: {total_contracts:,}")
print(f"Average contracts per code hash: {avg_contracts_per_hash:.2f}")

# Top code hashes by contract count - multiple tiers
print("\n=== Top Code Hashes by Contract Count ===")
columns_to_show = ['code_hash', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract', 'zero_lifespan_percentage']

for top_n in [1, 5, 10, 100]:
    print(f"\n--- Top {top_n} Code Hash{'es' if top_n > 1 else ''} by Contract Count ---")
    top_n_by_count = contracts_by_code_hash_df.nlargest(top_n, 'count')[columns_to_show]
    print(top_n_by_count)

# Top 5 code hashes by median lifespan (only considering hashes with >= 100 contracts)
print("\n=== Top 5 Code Hashes by Median Activity Span (min 100 contracts) ===")
significant_hashes = contracts_by_code_hash_df[contracts_by_code_hash_df['count'] >= 100]
top_by_lifespan = significant_hashes.nlargest(5, 'q50_lifespan')[['code_hash', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract', 'zero_lifespan_percentage']]
print(top_by_lifespan)

# Top 5 code hashes by total storage slots
print("\n=== Top 5 Code Hashes by Total Storage Slots ===")
top_by_storage = contracts_by_code_hash_df.nlargest(5, 'sum_total_storage_slots')[['code_hash', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract', 'zero_lifespan_percentage']]
print(top_by_storage)

# Top 5 code hashes by slots per contract
print("\n=== Top 5 Code Hashes by Storage Slots per Contract ===")
top_by_slots_per_contract = contracts_by_code_hash_df.nlargest(5, 'slots_per_contract')[['code_hash', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract', 'zero_lifespan_percentage']]
print(top_by_slots_per_contract)

# %% Deep State Analysis
print("\n" + "="*60)
print("DEEP STATE PATTERN ANALYSIS")
print("="*60)

# 1. Template vs Unique Implementation Analysis
print("\n=== 1. TEMPLATE vs UNIQUE IMPLEMENTATION DOMINANCE ===")

# Define template vs unique: Unique = count=1, Template = count>1
contracts_by_code_hash_df['pattern_type'] = contracts_by_code_hash_df['count'].apply(lambda x: 'Unique' if x == 1 else 'Template')

pattern_analysis = contracts_by_code_hash_df.groupby('pattern_type').agg({
    'code_hash': 'count',
    'count': 'sum',
    'sum_total_storage_slots': 'sum',
    'q50_lifespan': 'mean',
    'q75_lifespan': 'mean',
    'q90_lifespan': 'mean',
    'q95_lifespan': 'mean',
    'zero_lifespan_percentage': 'mean'
}).rename(columns={'code_hash': 'unique_patterns'})

pattern_analysis['contract_percentage'] = (pattern_analysis['count'] / total_contracts * 100).round(2)
pattern_analysis['storage_percentage'] = (pattern_analysis['sum_total_storage_slots'] / pattern_analysis['sum_total_storage_slots'].sum() * 100).round(2)

print("State Dominance by Pattern Type:")
print(pattern_analysis)

print(f"\nKey Insights:")
unique_contracts_pct = pattern_analysis.loc['Unique', 'contract_percentage'] if 'Unique' in pattern_analysis.index else 0
template_contracts_pct = pattern_analysis.loc['Template', 'contract_percentage'] if 'Template' in pattern_analysis.index else 0

unique_patterns = pattern_analysis.loc['Unique', 'unique_patterns'] if 'Unique' in pattern_analysis.index else 0
template_patterns = pattern_analysis.loc['Template', 'unique_patterns'] if 'Template' in pattern_analysis.index else 0

print(f"• Unique implementations: {unique_contracts_pct}% of contracts ({unique_patterns:,} unique patterns)")
print(f"• Template-based contracts: {template_contracts_pct}% of contracts ({template_patterns:,} reused patterns)")
print(f"• Template reuse efficiency: {(total_contracts - unique_patterns) / template_patterns:.1f} contracts per template pattern")

# 2. State Size Contribution Analysis  
print("\n=== 2. CODE PATTERNS DRIVING STATE SIZE ===")

# Calculate cumulative state contribution
contracts_sorted_by_storage = contracts_by_code_hash_df.sort_values('sum_total_storage_slots', ascending=False).copy()
contracts_sorted_by_storage['cumulative_storage'] = contracts_sorted_by_storage['sum_total_storage_slots'].cumsum()
contracts_sorted_by_storage['cumulative_storage_pct'] = (contracts_sorted_by_storage['cumulative_storage'] / contracts_sorted_by_storage['sum_total_storage_slots'].sum() * 100)

# Find concentration thresholds
top_10_storage_pct = contracts_sorted_by_storage.head(10)['cumulative_storage_pct'].iloc[-1]
top_100_storage_pct = contracts_sorted_by_storage.head(100)['cumulative_storage_pct'].iloc[-1]
top_1000_storage_pct = contracts_sorted_by_storage.head(1000)['cumulative_storage_pct'].iloc[-1]

print("State Size Concentration:")
print(f"• Top 10 code patterns control {top_10_storage_pct:.1f}% of total storage")
print(f"• Top 100 code patterns control {top_100_storage_pct:.1f}% of total storage") 
print(f"• Top 1,000 code patterns control {top_1000_storage_pct:.1f}% of total storage")

# Calculate cumulative contract count contribution
contracts_sorted_by_count = contracts_by_code_hash_df.sort_values('count', ascending=False).copy()
contracts_sorted_by_count['cumulative_contracts'] = contracts_sorted_by_count['count'].cumsum()
contracts_sorted_by_count['cumulative_contracts_pct'] = (contracts_sorted_by_count['cumulative_contracts'] / contracts_sorted_by_count['count'].sum() * 100)

# Find contract count concentration thresholds
top_1_contracts_pct = contracts_sorted_by_count.head(1)['cumulative_contracts_pct'].iloc[-1]
top_5_contracts_pct = contracts_sorted_by_count.head(5)['cumulative_contracts_pct'].iloc[-1]
top_10_contracts_pct = contracts_sorted_by_count.head(10)['cumulative_contracts_pct'].iloc[-1]
top_100_contracts_pct = contracts_sorted_by_count.head(100)['cumulative_contracts_pct'].iloc[-1]

print(f"\nContract Count Concentration:")
print(f"• Top 1 code pattern represents {top_1_contracts_pct:.1f}% of total contracts")
print(f"• Top 5 code patterns represent {top_5_contracts_pct:.1f}% of total contracts")
print(f"• Top 10 code patterns represent {top_10_contracts_pct:.1f}% of total contracts")
print(f"• Top 100 code patterns represent {top_100_contracts_pct:.1f}% of total contracts")

print(f"\nTop 10 Storage-Heavy Patterns:")
storage_heavy = contracts_sorted_by_storage.head(10)[['code_hash', 'count', 'sum_total_storage_slots', 'slots_per_contract', 'pattern_type']]
storage_heavy['storage_pct'] = (storage_heavy['sum_total_storage_slots'] / contracts_sorted_by_storage['sum_total_storage_slots'].sum() * 100).round(2)
print(storage_heavy)

# 3. Contract Lifecycle Analysis by Median Activity Span
print("\n=== 3. CONTRACT LIFECYCLE BY MEDIAN LIFESPAN ===")

# Define lifecycle categories by median lifespan (1 year = 2628700 blocks)
blocks_per_year = 2628700

def categorize_lifespan(q50_lifespan):
    """Categorize contracts by median lifespan in yearly intervals"""
    if q50_lifespan == 0:
        return '00 - Zero Activity Span'
    elif q50_lifespan <= blocks_per_year:
        return '01 - Up to 1 Year'
    elif q50_lifespan <= 2 * blocks_per_year:
        return '02 - 1 to 2 Years'
    elif q50_lifespan <= 3 * blocks_per_year:
        return '03 - 2 to 3 Years'
    elif q50_lifespan <= 4 * blocks_per_year:
        return '04 - 3 to 4 Years'
    elif q50_lifespan <= 5 * blocks_per_year:
        return '05 - 4 to 5 Years'
    elif q50_lifespan <= 6 * blocks_per_year:
        return '06 - 5 to 6 Years'
    elif q50_lifespan <= 7 * blocks_per_year:
        return '07 - 6 to 7 Years'
    elif q50_lifespan <= 8 * blocks_per_year:
        return '08 - 7 to 8 Years'
    else:
        return '09 - Over 8 Years'

contracts_by_code_hash_df['lifecycle_category'] = contracts_by_code_hash_df['q50_lifespan'].apply(categorize_lifespan)

lifecycle_analysis = contracts_by_code_hash_df.groupby('lifecycle_category').agg({
    'code_hash': 'count',
    'count': 'sum', 
    'sum_total_storage_slots': 'sum',
    'q50_lifespan': 'mean',
    'zero_lifespan_percentage': 'mean'
}).rename(columns={'code_hash': 'unique_patterns'})

lifecycle_analysis['contract_percentage'] = (lifecycle_analysis['count'] / total_contracts * 100).round(2)
lifecycle_analysis['storage_percentage'] = (lifecycle_analysis['sum_total_storage_slots'] / lifecycle_analysis['sum_total_storage_slots'].sum() * 100).round(2)

# Sort by category order
lifecycle_analysis = lifecycle_analysis.sort_index()

print("Contract Lifecycle by Median Activity Span:")
print(lifecycle_analysis)

print(f"\nActivity Span Distribution Insights:")
for category in lifecycle_analysis.index:
    patterns = lifecycle_analysis.loc[category, 'unique_patterns']
    contracts = lifecycle_analysis.loc[category, 'contract_percentage']
    storage = lifecycle_analysis.loc[category, 'storage_percentage']
    avg_lifespan = lifecycle_analysis.loc[category, 'q50_lifespan']
    print(f"• {category}: {patterns:,} patterns, {contracts}% contracts, {storage}% storage (avg: {avg_lifespan:,.0f} blocks)")

# Show top patterns in each major category
print(f"\n=== Top Patterns by Lifecycle Category ===")

# Zero lifespan patterns
zero_lifespan_patterns = contracts_by_code_hash_df[contracts_by_code_hash_df['lifecycle_category'] == '00 - Zero Activity Span'].nlargest(3, 'count')
if len(zero_lifespan_patterns) > 0:
    print(f"\nTop 3 Zero Activity Span Patterns:")
    print(zero_lifespan_patterns[['code_hash', 'count', 'sum_total_storage_slots', 'zero_lifespan_percentage']])

# Long-lived patterns (over 2 years)
long_lived_patterns = contracts_by_code_hash_df[
    contracts_by_code_hash_df['lifecycle_category'].isin([
        '03 - 2 to 3 Years', '04 - 3 to 4 Years', '05 - 4 to 5 Years', 
        '06 - 5 to 6 Years', '07 - 6 to 7 Years', '08 - 7 to 8 Years', '09 - Over 8 Years'
    ])
].nlargest(3, 'count')
if len(long_lived_patterns) > 0:
    print(f"\nTop 3 Long-lived Patterns (2+ years):")
    print(long_lived_patterns[['code_hash', 'count', 'lifecycle_category', 'q50_lifespan', 'zero_lifespan_percentage']])

# Show very long-lived patterns (over 6 years)
very_long_lived_patterns = contracts_by_code_hash_df[
    contracts_by_code_hash_df['lifecycle_category'].isin(['07 - 6 to 7 Years', '08 - 7 to 8 Years', '09 - Over 8 Years'])
].nlargest(3, 'count')
if len(very_long_lived_patterns) > 0:
    print(f"\nTop 3 Very Long-lived Patterns (6+ years):")
    print(very_long_lived_patterns[['code_hash', 'count', 'lifecycle_category', 'q50_lifespan', 'zero_lifespan_percentage']])

# 4. State Dependency Risk Analysis
print("\n=== 4. STATE DEPENDENCY RISK ANALYSIS ===")

# Calculate risk metrics for top patterns
top_patterns_risk = contracts_sorted_by_storage.head(20).copy()

# Single pattern failure risk
print("Critical Dependency Analysis:")
print(f"• If top code pattern failed, {top_patterns_risk.iloc[0]['sum_total_storage_slots']:,} storage slots affected")
print(f"• If top code pattern failed, {top_patterns_risk.iloc[0]['count']:,} contracts affected")

# Cascading failure scenarios
top_5_storage = top_patterns_risk.head(5)['sum_total_storage_slots'].sum()
top_5_contracts = top_patterns_risk.head(5)['count'].sum()
total_storage = contracts_by_code_hash_df['sum_total_storage_slots'].sum()

print(f"• Top 5 patterns represent {top_5_storage/total_storage*100:.1f}% of state")
print(f"• Top 5 patterns represent {top_5_contracts/total_contracts*100:.1f}% of contracts")

# Network resilience metrics
patterns_for_50pct_storage = len(contracts_sorted_by_storage[contracts_sorted_by_storage['cumulative_storage_pct'] <= 50])
patterns_for_90pct_storage = len(contracts_sorted_by_storage[contracts_sorted_by_storage['cumulative_storage_pct'] <= 90])

print(f"\nNetwork Resilience:")
print(f"• {patterns_for_50pct_storage} code patterns control 50% of state")
print(f"• {patterns_for_90pct_storage} code patterns control 90% of state")

# Calculate Gini coefficient for code pattern concentration
def gini_coefficient(x):
    """Calculate Gini coefficient"""
    sorted_x = np.sort(x)
    n = len(x)
    cumsum = np.cumsum(sorted_x)
    return (2 * np.sum((np.arange(1, n+1) * sorted_x))) / (n * cumsum[-1]) - (n + 1) / n

storage_gini = gini_coefficient(contracts_by_code_hash_df['sum_total_storage_slots'].values)
contract_gini = gini_coefficient(contracts_by_code_hash_df['count'].values)

print(f"\nConcentration Metrics (Gini Coefficients):")
print(f"• Storage concentration: {storage_gini:.3f} (0=equal, 1=total concentration)")
print(f"• Contract deployment concentration: {contract_gini:.3f}")

# Summary risk assessment
print(f"\n🎯 PROTOCOL RISK SUMMARY:")
if storage_gini > 0.8:
    print("• HIGH RISK: Storage extremely concentrated in few patterns")
elif storage_gini > 0.6:
    print("• MEDIUM RISK: Storage moderately concentrated")
else:
    print("• LOW RISK: Storage relatively distributed")

if top_10_storage_pct > 70:
    print("• CRITICAL: Top 10 patterns control majority of state")
elif top_10_storage_pct > 50:
    print("• HIGH RISK: Top 10 patterns control >50% of state")
else:
    print("• MANAGEABLE: State reasonably distributed across patterns")

# %% Create Deep State Analysis Visualizations
print("\n=== Creating Deep State Analysis Charts ===")

def plot_contract_distribution():
    """Plot contract distribution: Template vs Unique as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    pattern_counts = pattern_analysis['count']
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[4]]
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(pattern_counts.values, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, pattern_counts.values, pattern_counts.index))
    
    # Template (smaller segment) - position with arrow
    template_wedge, template_count, template_label = labels_data[0]  # Template is index 0
    template_percentage = template_count / pattern_counts.values.sum() * 100
    template_angle = (template_wedge.theta1 + template_wedge.theta2) / 2
    x = np.cos(np.radians(template_angle))
    y = np.sin(np.radians(template_angle))
    
    # Arrow and label for template
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{template_label.replace("_", " ")}}}$\n{int(template_count):,} ({template_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    # Unique (larger segment) - position with arrow
    unique_wedge, unique_count, unique_label = labels_data[1]  # Unique is index 1
    unique_percentage = unique_count / pattern_counts.values.sum() * 100
    unique_angle = (unique_wedge.theta1 + unique_wedge.theta2) / 2
    x = np.cos(np.radians(unique_angle))
    y = np.sin(np.radians(unique_angle))
    
    # Arrow and label for unique
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{unique_label.replace("_", " ")}}}$\n{int(unique_count):,} ({unique_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Contract Count: Unique vs. Template', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_contracts = pattern_counts.values.sum()
    ax.text(2.3, 1.8, f'Total: {total_contracts:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_storage_by_pattern_type():
    """Plot storage usage by pattern type as pie chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    storage_by_type = pattern_analysis['sum_total_storage_slots']
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[4]]
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(storage_by_type.values, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, storage_by_type.values, storage_by_type.index))
    
    # Template (smaller segment) - position with arrow
    template_wedge, template_value, template_label = labels_data[0]  # Template is index 0
    template_percentage = template_value / storage_by_type.values.sum() * 100
    template_angle = (template_wedge.theta1 + template_wedge.theta2) / 2
    x = np.cos(np.radians(template_angle))
    y = np.sin(np.radians(template_angle))
    
    # Arrow and label for template
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{template_label.replace("_", " ")}}}$\n{int(template_value):,} ({template_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    # Unique (larger segment) - position with arrow
    unique_wedge, unique_value, unique_label = labels_data[1]  # Unique is index 1
    unique_percentage = unique_value / storage_by_type.values.sum() * 100
    unique_angle = (unique_wedge.theta1 + unique_wedge.theta2) / 2
    x = np.cos(np.radians(unique_angle))
    y = np.sin(np.radians(unique_angle))
    
    # Arrow and label for unique
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{unique_label.replace("_", " ")}}}$\n{int(unique_value):,} ({unique_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Storage Slot Count: Unique vs. Template', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_storage_slots = storage_by_type.values.sum()
    ax.text(2.3, 1.8, f'Total: {total_storage_slots:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_bytecode_count_by_pattern_type():
    """Plot bytecode count by pattern type as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    # Calculate bytecode counts for Template vs Unique
    template_bytecode_count = pattern_analysis.loc['Template', 'unique_patterns'] if 'Template' in pattern_analysis.index else 0
    unique_bytecode_count = pattern_analysis.loc['Unique', 'unique_patterns'] if 'Unique' in pattern_analysis.index else 0
    
    bytecode_counts = [template_bytecode_count, unique_bytecode_count]
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[4]]
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(bytecode_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, bytecode_counts, ['Template', 'Unique']))
    
    # Template (smaller segment) - position with arrow
    template_wedge, template_count, template_label = labels_data[0]  # Template is index 0
    template_percentage = template_count / sum(bytecode_counts) * 100
    template_angle = (template_wedge.theta1 + template_wedge.theta2) / 2
    x = np.cos(np.radians(template_angle))
    y = np.sin(np.radians(template_angle))
    
    # Arrow and label for template
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{template_label.replace("_", " ")}}}$\n{int(template_count):,} ({template_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    # Unique (larger segment) - position with arrow
    unique_wedge, unique_count, unique_label = labels_data[1]  # Unique is index 1
    unique_percentage = unique_count / sum(bytecode_counts) * 100
    unique_angle = (unique_wedge.theta1 + unique_wedge.theta2) / 2
    x = np.cos(np.radians(unique_angle))
    y = np.sin(np.radians(unique_angle))
    
    # Arrow and label for unique
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{unique_label.replace("_", " ")}}}$\n{int(unique_count):,} ({unique_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Bytecode Count: Unique vs. Template', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_bytecodes = sum(bytecode_counts)
    ax.text(2.3, 1.8, f'Total: {total_bytecodes:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_template_bytecode_cdf():
    """Plot CDF for template bytecode patterns showing contract count distribution"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get template patterns (count > 1) and their contract counts
    template_patterns = contracts_by_code_hash_df[contracts_by_code_hash_df['count'] > 1]['count'].sort_values()
    n_templates = len(template_patterns)
    
    # Calculate cumulative proportions
    cumulative_proportions = np.arange(1, n_templates + 1) / n_templates
    
    # Plot CDF
    ax.plot(template_patterns, cumulative_proportions, color=STANDARD_COLORS[4], linewidth=2)
    
    # Customize the chart
    ax.set_xlabel('Contract Count (log scale)', fontsize=12)
    ax.set_ylabel('Cumulative Proportion of Templates', fontsize=12)
    ax.set_title('Cumulative Distribution of Contracts per Template Bytecode', fontsize=14, fontweight='bold')
    ax.set_xscale('log')  # Use log scale for x-axis to handle wide range
    
    # Set y-axis to show percentages from 0 to 100%
    ax.set_ylim(0, 1)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 0.9, 0.95, 1.0])
    ax.set_yticklabels(['0%', '25%', '50%', '75%', '90%', '95%', '100%'])
    
    # Add some key percentile markers with better positioning
    percentiles = [0.5, 0.9, 0.95, 0.99]
    label_positions = [0.45, 0.85, 0.88, 0.92]  # Staggered y positions to avoid overlap
    
    for i, p in enumerate(percentiles):
        value = template_patterns.quantile(p)
        ax.axvline(x=value, color='red', linestyle='--', alpha=0.5)
        
        # Position labels at different heights to avoid overlap
        y_pos = label_positions[i]
        ax.text(value, y_pos, f'{p*100:.0f}%\n({value:.0f})', 
               ha='center', va='center', fontsize=9, 
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='red', alpha=0.9))
    
    plt.tight_layout()
    plt.show()

def plot_template_bytecode_lorenz_curve():
    """Plot Lorenz curve showing concentration of contract deployment among template bytecode patterns"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get template patterns (count > 1) and their contract counts, sorted ascending
    template_patterns = contracts_by_code_hash_df[contracts_by_code_hash_df['count'] > 1]['count'].sort_values().reset_index(drop=True)
    n_templates = len(template_patterns)
    total_contracts = template_patterns.sum()
    
    # Calculate cumulative proportions (starting from 0)
    cumulative_templates = np.concatenate([[0], np.arange(1, n_templates + 1) / n_templates * 100])
    cumulative_contracts = np.concatenate([[0], template_patterns.cumsum() / total_contracts * 100])
    
    # Plot Lorenz curve
    ax.plot(cumulative_templates, cumulative_contracts, color=STANDARD_COLORS[4], linewidth=3, label='Lorenz Curve')
    
    # Plot line of perfect equality (45-degree line)
    ax.plot([0, 100], [0, 100], color='black', linestyle='--', linewidth=2, alpha=0.7, label='Perfect Equality')
    
    # Fill area between curves to show inequality
    ax.fill_between(cumulative_templates, cumulative_contracts, cumulative_templates, 
                    alpha=0.3, color=STANDARD_COLORS[4], label='Inequality Area')
    
    # Customize the chart
    ax.set_xlabel('Cumulative % of Template Bytecodes (Ranked by Contract Count)', fontsize=12)
    ax.set_ylabel('Cumulative % of Contracts Deployed', fontsize=12)
    ax.set_title('Contract Deployment Concentration Among Template Bytecodes', fontsize=14, fontweight='bold')
    ax.legend(fontsize=11, loc='upper center')
    
    # Set axis limits and ticks
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.set_xticks([0, 20, 40, 60, 80, 100])
    ax.set_yticks([0, 20, 40, 60, 80, 100])
    ax.set_xticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    ax.set_yticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    
    # Calculate Gini coefficient properly
    # Gini = (Area between line of equality and Lorenz curve) / (Area under line of equality)
    # Using trapezoidal rule for numerical integration
    area_under_lorenz = np.trapz(cumulative_contracts, cumulative_templates) / 100  # Normalize
    area_under_equality = 50  # Triangle area under 45-degree line (0.5 * 100 * 100 / 100)
    gini_coefficient = (area_under_equality - area_under_lorenz) / area_under_equality
    
    # Add Gini coefficient as text
    ax.text(0.05, 0.85, f'Gini Coefficient: {gini_coefficient:.3f}', 
           transform=ax.transAxes, fontsize=12, fontweight='bold',
           bbox=dict(boxstyle='round,pad=0.5', facecolor='white', edgecolor='black', alpha=0.9))
    
    # Add interpretation text
    interpretation = "Gini = 0: Perfect equality\nGini = 1: Maximum inequality\nCurve further from diagonal = more inequality"
    ax.text(0.05, 0.90, interpretation, transform=ax.transAxes, fontsize=10, color='white',
           bbox=dict(boxstyle='round,pad=0.3', facecolor=STANDARD_COLORS[0], alpha=0.8))
    
    # Add key points with better positioning
    key_percentages = [50, 99]
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[4]]
    
    for i, p in enumerate(key_percentages):
        # Find the closest index for this percentile
        idx = int(p / 100 * n_templates)
        if idx < len(cumulative_contracts) - 1:  # -1 because we added a 0 at the beginning
            x_val = cumulative_templates[idx]
            y_val = cumulative_contracts[idx]
            
            ax.plot(x_val, y_val, 'o', color=colors[i], markersize=8, markeredgecolor='black', markeredgewidth=1)
            
            # Position annotations to avoid overlap
            if p <= 80:
                xytext = (x_val + 10, y_val + 10)
                ha = 'left'
            else:
                xytext = (x_val - 10, y_val + 10)
                ha = 'right'
                
            ax.annotate(f'{p}% of templates\n{y_val:.1f}% of contracts', 
                       xy=(x_val, y_val), xytext=xytext,
                       arrowprops=dict(arrowstyle='->', color=colors[i], alpha=0.7),
                       fontsize=9, ha=ha, va='center',
                       bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=colors[i], alpha=0.9))
    
    plt.tight_layout()
    plt.show()

# Execute visualizations
plot_contract_distribution()
plot_storage_by_pattern_type()
plot_bytecode_count_by_pattern_type()
plot_template_bytecode_cdf()
plot_template_bytecode_lorenz_curve()

# %% Load deployer data
print("\n" + "="*60)
print("DEPLOYER ECOSYSTEM ANALYSIS")
print("="*60)

# Load contracts by deployer data
print("\n=== Loading Deployer Data ===")
contracts_by_deployer_df = run_query("SELECT * FROM default.contracts_by_deployer")
print(f"Loaded {len(contracts_by_deployer_df):,} unique deployers")

# %% Basic Deployer Statistics
# Add calculated fields
contracts_by_deployer_df['slots_per_contract'] = contracts_by_deployer_df['sum_total_storage_slots'] / contracts_by_deployer_df['count']

print("\n=== Basic Deployer Statistics ===")
total_deployers = len(contracts_by_deployer_df)
total_contracts = contracts_by_deployer_df['count'].sum()
avg_contracts_per_deployer = contracts_by_deployer_df['count'].mean()
median_contracts_per_deployer = contracts_by_deployer_df['count'].median()
max_contracts_by_single_deployer = contracts_by_deployer_df['count'].max()

print(f"Total unique deployers: {total_deployers:,}")
print(f"Total contracts deployed: {total_contracts:,}")
print(f"Average contracts per deployer: {avg_contracts_per_deployer:.2f}")
print(f"Median contracts per deployer: {median_contracts_per_deployer:.0f}")
print(f"Max contracts by single deployer: {max_contracts_by_single_deployer:,}")

# Print top 5 deployers by contract count
top_5_deployers = contracts_by_deployer_df.nlargest(5, 'count')
print(f"\n=== Top 5 Deployers by Contract Count ===")
print(top_5_deployers)

# %% Single vs Multiple Contract Deployer Analysis
print("\n=== Single vs Multiple Contract Deployer Analysis ===")

# Categorize deployers
single_contract_deployers = contracts_by_deployer_df[contracts_by_deployer_df['count'] == 1]
multiple_contract_deployers = contracts_by_deployer_df[contracts_by_deployer_df['count'] > 1]

print(f"Single contract deployers: {len(single_contract_deployers):,} ({len(single_contract_deployers)/total_deployers*100:.1f}%)")
print(f"Multiple contract deployers: {len(multiple_contract_deployers):,} ({len(multiple_contract_deployers)/total_deployers*100:.1f}%)")

# Create summary dataframe
deployer_comparison = pd.DataFrame({
    'deployer_count': [len(single_contract_deployers), len(multiple_contract_deployers)],
    'total_contracts': [single_contract_deployers['count'].sum(), multiple_contract_deployers['count'].sum()],
    'total_storage_slots': [single_contract_deployers['sum_total_storage_slots'].sum(), 
                           multiple_contract_deployers['sum_total_storage_slots'].sum()],
    'avg_q50_contract_lifespan': [single_contract_deployers['q50_lifespan'].mean(), 
                             multiple_contract_deployers['q50_lifespan'].mean()],
    'avg_storage_per_contract': [single_contract_deployers['slots_per_contract'].mean(),
                               multiple_contract_deployers['slots_per_contract'].mean()],
    'success_rate': [(single_contract_deployers['q50_lifespan'] > 0).mean() * 100,
                    (multiple_contract_deployers['q50_lifespan'] > 0).mean() * 100]
}, index=['Single Contract', 'Multiple Contracts'])

print("\n=== Deployer Comparison Summary ===")
print(deployer_comparison.round(2))

# Calculate additional insights
avg_contracts_multiple = multiple_contract_deployers['count'].mean()
median_contracts_multiple = multiple_contract_deployers['count'].median()
max_contracts_multiple = multiple_contract_deployers['count'].max()

print(f"\n=== Multiple Contract Deployer Details ===")
print(f"Average contracts per multiple-deployer: {avg_contracts_multiple:.2f}")
print(f"Median contracts per multiple-deployer: {median_contracts_multiple:.0f}")
print(f"Maximum contracts by single deployer: {max_contracts_multiple:,}")

# Top deployers by contract count
top_deployers = multiple_contract_deployers.nlargest(10, 'count')[['count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract']]
print(f"\n=== Top 10 Deployers by Contract Count ===")
print(top_deployers)

# Distribution analysis of multiple contract deployers
print(f"\n=== Multiple Contract Deployer Distribution ===")
contract_count_bins = [1, 2, 5, 10, 50, 100, float('inf')]
contract_count_labels = ['2 contracts', '3-5 contracts', '6-10 contracts', 
                        '11-50 contracts', '51-100 contracts', '100+ contracts']

multiple_contract_deployers['contract_count_category'] = pd.cut(
    multiple_contract_deployers['count'], 
    bins=contract_count_bins, 
    labels=contract_count_labels, 
    right=True, 
    include_lowest=False
)

distribution_summary = multiple_contract_deployers['contract_count_category'].value_counts().sort_index()
print(distribution_summary)

# %% Visualization Functions for Deployer Analysis
def plot_deployer_count_comparison():
    """Plot deployer count comparison as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    deployer_counts = [len(multiple_contract_deployers), len(single_contract_deployers)]
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[4]]
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(deployer_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, deployer_counts, ['Multiple', 'Single']))
    
    # Multiple (smaller segment) - position with arrow
    multiple_wedge, multiple_count, multiple_label = labels_data[0]  # Multiple is index 0
    multiple_percentage = multiple_count / sum(deployer_counts) * 100
    multiple_angle = (multiple_wedge.theta1 + multiple_wedge.theta2) / 2
    x = np.cos(np.radians(multiple_angle))
    y = np.sin(np.radians(multiple_angle))
    
    # Arrow and label for multiple
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{multiple_label.replace("_", " ")}}}$\n{int(multiple_count):,} ({multiple_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    # Single (larger segment) - position with arrow
    single_wedge, single_count, single_label = labels_data[1]  # Single is index 1
    single_percentage = single_count / sum(deployer_counts) * 100
    single_angle = (single_wedge.theta1 + single_wedge.theta2) / 2
    x = np.cos(np.radians(single_angle))
    y = np.sin(np.radians(single_angle))
    
    # Arrow and label for single
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{single_label.replace("_", " ")}}}$\n{int(single_count):,} ({single_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Deployer Count: Single vs. Multiple', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_deployers = sum(deployer_counts)
    ax.text(2.3, 1.8, f'Total: {total_deployers:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_contract_count_comparison():
    """Plot total contracts by deployer type as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    contract_counts = [single_contract_deployers['count'].sum(), multiple_contract_deployers['count'].sum()]
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(contract_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, contract_counts, ['Single', 'Multiple']))
    
    # Single (smaller segment) - position with arrow
    single_wedge, single_count, single_label = labels_data[0]  # Single is index 0
    single_percentage = single_count / sum(contract_counts) * 100
    single_angle = (single_wedge.theta1 + single_wedge.theta2) / 2
    x = np.cos(np.radians(single_angle))
    y = np.sin(np.radians(single_angle))
    
    # Arrow and label for single
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{single_label.replace("_", " ")}}}$\n{int(single_count):,} ({single_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    # Multiple (larger segment) - position with arrow
    multiple_wedge, multiple_count, multiple_label = labels_data[1]  # Multiple is index 1
    multiple_percentage = multiple_count / sum(contract_counts) * 100
    multiple_angle = (multiple_wedge.theta1 + multiple_wedge.theta2) / 2
    x = np.cos(np.radians(multiple_angle))
    y = np.sin(np.radians(multiple_angle))
    
    # Arrow and label for multiple
    ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                arrowprops=dict(arrowstyle='-', color='black', lw=1))
    label_text = f'$\\bf{{{multiple_label.replace("_", " ")}}}$\n{int(multiple_count):,} ({multiple_percentage:.1f}%)'
    ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Total Contracts: Single vs. Multiple', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_contracts = sum(contract_counts)
    ax.text(2.3, 1.8, f'Total: {total_contracts:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_multiple_deployer_distribution():
    """Plot distribution of multiple contract deployers by contract count"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 8))
    
    # 1. Bar chart of distribution
    distribution_counts = distribution_summary.values
    distribution_labels = distribution_summary.index
    
    bars1 = ax1.bar(range(len(distribution_labels)), distribution_counts, 
                   color=STANDARD_COLORS[6])
    ax1.set_title('Distribution of Multiple Contract Deployers', fontsize=14, fontweight='bold')
    ax1.set_ylabel('Number of Deployers')
    ax1.set_xlabel('Contract Count Category')
    ax1.set_xticks(range(len(distribution_labels)))
    ax1.set_xticklabels(distribution_labels, rotation=45, ha='right')
    
    for i, v in enumerate(distribution_counts):
        ax1.text(i, v + v*0.01, f'{v:,}', ha='center', va='bottom', fontweight='bold')
    
    # 2. Cumulative percentage
    cumulative_counts = distribution_summary.cumsum()
    cumulative_percentages = cumulative_counts / cumulative_counts.iloc[-1] * 100
    
    ax2.plot(range(len(distribution_labels)), cumulative_percentages, 
            marker='o', linewidth=3, markersize=8, color=STANDARD_COLORS[4])
    ax2.set_title('Cumulative Distribution of Multiple Contract Deployers', fontsize=14, fontweight='bold')
    ax2.set_ylabel('Cumulative Percentage (%)')
    ax2.set_xlabel('Contract Count Category')
    ax2.set_xticks(range(len(distribution_labels)))
    ax2.set_xticklabels(distribution_labels, rotation=45, ha='right')
    ax2.grid(True, alpha=0.3)
    
    for i, v in enumerate(cumulative_percentages):
        ax2.text(i, v + 1, f'{v:.1f}%', ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_deployer_success_analysis():
    """Plot success rate analysis between deployer types"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 8))
    
    # 1. Success rate comparison
    success_rates = [(single_contract_deployers['q50_lifespan'] > 0).mean() * 100,
                    (multiple_contract_deployers['q50_lifespan'] > 0).mean() * 100]
    deployer_labels = ['Single Contract', 'Multiple Contracts']
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[4]]  # Blue, Orange-red
    
    bars1 = ax1.bar(deployer_labels, success_rates, color=colors, alpha=0.8)
    ax1.set_title('Contract Success Rate by Deployer Type', fontsize=14, fontweight='bold')
    ax1.set_ylabel('Success Rate (%)')
    ax1.set_ylim(0, 100)
    
    for i, v in enumerate(success_rates):
        ax1.text(i, v + 1, f'{v:.1f}%', ha='center', va='bottom', fontweight='bold')
    
    # 2. Activity Span distribution comparison (log scale)
    single_nonzero = single_contract_deployers[single_contract_deployers['q50_lifespan'] > 0]['q50_lifespan']
    multiple_nonzero = multiple_contract_deployers[multiple_contract_deployers['q50_lifespan'] > 0]['q50_lifespan']
    
    ax2.hist([single_nonzero, multiple_nonzero], bins=50, alpha=0.7, 
            label=['Single Contract', 'Multiple Contracts'], color=colors, density=True)
    ax2.set_title('Contract Activity Span Distribution (Non-Zero Only)', fontsize=14, fontweight='bold')
    ax2.set_xlabel('Contract Activity Span (blocks)')
    ax2.set_ylabel('Density')
    ax2.set_xscale('log')
    ax2.legend()
    ax2.grid(True, alpha=0.3)
    
    plt.tight_layout()
    plt.show()

# %% Additional Analysis: Storage Efficiency and Concentration
print("\n=== Advanced Deployer Analysis ===")

# Storage efficiency analysis
print("\n=== Storage Efficiency Analysis ===")
single_avg_efficiency = (single_contract_deployers['sum_total_storage_slots'] / single_contract_deployers['count']).mean()
multiple_avg_efficiency = (multiple_contract_deployers['sum_total_storage_slots'] / multiple_contract_deployers['count']).mean()

print(f"Average storage slots per contract (Single deployers): {single_avg_efficiency:.1f}")
print(f"Average storage slots per contract (Multiple deployers): {multiple_avg_efficiency:.1f}")
print(f"Storage efficiency ratio (Multiple/Single): {multiple_avg_efficiency/single_avg_efficiency:.2f}")

# Top performers analysis
print(f"\n=== Top Multiple Contract Deployers Performance ===")
top_10_multiple = multiple_contract_deployers.nlargest(10, 'count')
top_10_stats = {
    'avg_contracts_per_deployer': top_10_multiple['count'].mean(),
    'avg_lifespan': top_10_multiple['q50_lifespan'].mean(),
    'avg_storage_per_contract': top_10_multiple['slots_per_contract'].mean(),
    'success_rate': (top_10_multiple['q50_lifespan'] > 0).mean() * 100
}

print(f"Top 10 multiple deployers average contracts: {top_10_stats['avg_contracts_per_deployer']:.1f}")
print(f"Top 10 multiple deployers average lifespan: {top_10_stats['avg_lifespan']:.0f} blocks")
print(f"Top 10 multiple deployers average storage per contract: {top_10_stats['avg_storage_per_contract']:.1f}")
print(f"Top 10 multiple deployers success rate: {top_10_stats['success_rate']:.1f}%")

# %% Contract Concentration Analysis by Top Deployers
print(f"\n=== Contract Concentration Analysis ===")

# Calculate total contracts
total_contracts_all = contracts_by_deployer_df['count'].sum()

# Sort deployers by contract count (descending)
deployers_sorted = contracts_by_deployer_df.sort_values('count', ascending=False)

# Calculate concentration for top N deployers
top_ns = [1, 5, 10, 20, 100, 500, 1000]
concentration_results = []

for top_n in top_ns:
    top_n_deployers = deployers_sorted.head(top_n)
    contracts_by_top_n = top_n_deployers['count'].sum()
    percentage = (contracts_by_top_n / total_contracts_all) * 100
    
    concentration_results.append({
        'top_n': top_n,
        'contracts': contracts_by_top_n,
        'percentage': percentage
    })
    
    print(f"Top {top_n} deployer{'s' if top_n > 1 else ''}: {contracts_by_top_n:,} contracts ({percentage:.2f}%)")

# Create DataFrame for visualization
concentration_df = pd.DataFrame(concentration_results)

def plot_contract_concentration():
    """Plot contract concentration by top deployers"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    bars = ax.bar(range(len(concentration_df)), concentration_df['percentage'], 
                  color=STANDARD_COLORS[6], alpha=0.8)
    ax.set_title('Contract Concentration by Top Deployers', fontsize=14, fontweight='bold')
    ax.set_ylabel('Percentage of Total Contracts (%)')
    ax.set_xlabel('Top N Deployers')
    ax.set_xticks(range(len(concentration_df)))
    ax.set_xticklabels([f'Top {n}' for n in concentration_df['top_n']])
    
    # Set y-axis limits to accommodate labels
    max_value = concentration_df['percentage'].max()
    ax.set_ylim(0, max_value * 1.15)
    
    for i, (idx, row) in enumerate(concentration_df.iterrows()):
        percentage = row['percentage']
        contracts = row['contracts']
        ax.text(i, percentage + percentage*0.02, f'{percentage:.2f}%\n({contracts:,} contracts)', 
                ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_deployer_cdf():
    """Plot CDF for deployer contract count distribution"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get contract counts for all deployers
    contract_counts = contracts_by_deployer_df['count'].sort_values()
    n_deployers = len(contract_counts)
    
    # Calculate cumulative proportions
    cumulative_proportions = np.arange(1, n_deployers + 1) / n_deployers
    
    # Plot CDF
    ax.plot(contract_counts, cumulative_proportions, color=STANDARD_COLORS[4], linewidth=2)
    
    # Customize the chart
    ax.set_xlabel('Contract Count (log scale)', fontsize=12)
    ax.set_ylabel('Cumulative Proportion of Deployers', fontsize=12)
    ax.set_title('Cumulative Distribution of Contracts per Deployer', fontsize=14, fontweight='bold')
    ax.set_xscale('log')  # Use log scale for x-axis to handle wide range
    ax.grid(True, alpha=0.3)
    
    # Set y-axis to show percentages from 0 to 100%
    ax.set_ylim(0, 1)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 0.9, 0.95, 1.0])
    ax.set_yticklabels(['0%', '25%', '50%', '75%', '90%', '95%', '100%'])
    
    # Add some key percentile markers with better positioning
    percentiles = [0.5, 0.9, 0.95, 0.99]
    label_positions = [0.45, 0.85, 0.88, 0.92]  # Staggered y positions to avoid overlap
    
    for i, p in enumerate(percentiles):
        value = contract_counts.quantile(p)
        ax.axvline(x=value, color='red', linestyle='--', alpha=0.5)
        
        # Position labels at different heights to avoid overlap
        y_pos = label_positions[i]
        ax.text(value, y_pos, f'{p*100:.0f}%\n({value:.0f})', 
               ha='center', va='center', fontsize=9, 
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='red', alpha=0.9))
    
    plt.tight_layout()
    plt.show()

def plot_deployer_lorenz_curve():
    """Plot Lorenz curve showing concentration of contract deployment among deployers"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get contract counts for all deployers, sorted ascending
    contract_counts = contracts_by_deployer_df['count'].sort_values().reset_index(drop=True)
    n_deployers = len(contract_counts)
    total_contracts = contract_counts.sum()
    
    # Calculate cumulative proportions (starting from 0)
    cumulative_deployers = np.concatenate([[0], np.arange(1, n_deployers + 1) / n_deployers * 100])
    cumulative_contracts = np.concatenate([[0], contract_counts.cumsum() / total_contracts * 100])
    
    # Plot Lorenz curve
    ax.plot(cumulative_deployers, cumulative_contracts, color=STANDARD_COLORS[4], linewidth=3, label='Lorenz Curve')
    
    # Plot line of perfect equality (45-degree line)
    ax.plot([0, 100], [0, 100], color='black', linestyle='--', linewidth=2, alpha=0.7, label='Perfect Equality')
    
    # Fill area between curves to show inequality
    ax.fill_between(cumulative_deployers, cumulative_contracts, cumulative_deployers, 
                    alpha=0.3, color=STANDARD_COLORS[4], label='Inequality Area')
    
    # Customize the chart
    ax.set_xlabel('Cumulative % of Deployers (Ranked by Contract Count)', fontsize=12)
    ax.set_ylabel('Cumulative % of Contracts Deployed', fontsize=12)
    ax.set_title('Contract Deployment Concentration Among Deployers', fontsize=14, fontweight='bold')
    ax.legend(fontsize=11, loc='upper center')
    
    # Set axis limits and ticks
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.set_xticks([0, 20, 40, 60, 80, 100])
    ax.set_yticks([0, 20, 40, 60, 80, 100])
    ax.set_xticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    ax.set_yticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    
    # Calculate Gini coefficient properly
    # Gini = (Area between line of equality and Lorenz curve) / (Area under line of equality)
    # Using trapezoidal rule for numerical integration
    area_under_lorenz = np.trapz(cumulative_contracts, cumulative_deployers) / 100  # Normalize
    area_under_equality = 50  # Triangle area under 45-degree line (0.5 * 100 * 100 / 100)
    gini_coefficient = (area_under_equality - area_under_lorenz) / area_under_equality
    
    # Add Gini coefficient as text
    ax.text(0.05, 0.85, f'Gini Coefficient: {gini_coefficient:.3f}', 
           transform=ax.transAxes, fontsize=12, fontweight='bold',
           bbox=dict(boxstyle='round,pad=0.5', facecolor='white', edgecolor='black', alpha=0.9))
    
    # Add interpretation text
    interpretation = "Gini = 0: Perfect equality\nGini = 1: Maximum inequality\nCurve further from diagonal = more inequality"
    ax.text(0.05, 0.90, interpretation, transform=ax.transAxes, fontsize=10, color='white',
           bbox=dict(boxstyle='round,pad=0.3', facecolor=STANDARD_COLORS[0], alpha=0.8))
    
    # Add key points with better positioning
    key_percentages = [50, 99]
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[4]]
    
    for i, p in enumerate(key_percentages):
        # Find the closest index for this percentile
        idx = int(p / 100 * n_deployers)
        if idx < len(cumulative_contracts) - 1:  # -1 because we added a 0 at the beginning
            x_val = cumulative_deployers[idx]
            y_val = cumulative_contracts[idx]
            
            ax.plot(x_val, y_val, 'o', color=colors[i], markersize=8, markeredgecolor='black', markeredgewidth=1)
            
            # Position annotations to avoid overlap
            if p <= 80:
                xytext = (x_val + 10, y_val + 10)
                ha = 'left'
            else:
                xytext = (x_val - 10, y_val + 10)
                ha = 'right'
                
            ax.annotate(f'{p}% of deployers\n{y_val:.1f}% of contracts', 
                       xy=(x_val, y_val), xytext=xytext,
                       arrowprops=dict(arrowstyle='->', color=colors[i], alpha=0.7),
                       fontsize=9, ha=ha, va='center',
                       bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=colors[i], alpha=0.9))
    
    plt.tight_layout()
    plt.show()

def plot_deployer_power_law():
    """Plot power law distribution for deployer contract counts"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(20, 8))
    
    # Get contract counts for all deployers
    contract_counts = contracts_by_deployer_df['count'].sort_values(ascending=False)
    n_deployers = len(contract_counts)
    
    # ===== LEFT SUBPLOT: RANK-SIZE PLOT (LOG-LOG) =====
    # Create rank (1, 2, 3, ..., n)
    ranks = np.arange(1, n_deployers + 1)
    
    # Plot rank vs contract count on log-log scale
    ax1.loglog(ranks, contract_counts, 'o', markersize=2, alpha=0.6, color=STANDARD_COLORS[4])
    
    # Fit power law to the data (for the top portion)
    # Use top 10% of deployers for fitting to avoid noise from single-contract deployers
    top_10_percent = int(0.1 * n_deployers)
    if top_10_percent > 100:  # Ensure we have enough points
        fit_ranks = ranks[:top_10_percent]
        fit_counts = contract_counts.iloc[:top_10_percent]
        
        # Fit power law: y = a * x^(-alpha)
        # Taking log: log(y) = log(a) - alpha * log(x)
        log_ranks = np.log(fit_ranks)
        log_counts = np.log(fit_counts)
        
        # Linear regression on log-log data
        coeffs = np.polyfit(log_ranks, log_counts, 1)
        alpha = -coeffs[0]  # Power law exponent
        log_a = coeffs[1]   # log(scaling constant)
        
        # Plot fitted line
        fit_line = np.exp(log_a) * ranks**(-alpha)
        ax1.loglog(ranks, fit_line, '--', color=STANDARD_COLORS[6], linewidth=2, 
                  label=f'Power Law Fit: α = {alpha:.2f}')
    
    ax1.set_xlabel('Rank (log scale)', fontsize=12)
    ax1.set_ylabel('Contract Count (log scale)', fontsize=12)
    ax1.set_title('Deployer Rank-Size Distribution (Power Law)', fontsize=14, fontweight='bold')
    ax1.grid(True, alpha=0.3)
    ax1.legend()
    
    # Add annotations for key points
    ax1.annotate(f'Top deployer: {contract_counts.iloc[0]:,} contracts', 
                xy=(1, contract_counts.iloc[0]), xytext=(10, contract_counts.iloc[0]/2),
                arrowprops=dict(arrowstyle='->', color='red', alpha=0.7),
                fontsize=10, bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='red'))
    
    # ===== RIGHT SUBPLOT: FREQUENCY DISTRIBUTION =====
    # Create histogram of contract counts
    unique_counts, frequencies = np.unique(contract_counts, return_counts=True)
    
    # Plot frequency vs contract count on log-log scale
    ax2.loglog(unique_counts, frequencies, 'o', markersize=4, alpha=0.7, color=STANDARD_COLORS[2])
    
    # Fit power law to frequency distribution (excluding single contracts to reduce noise)
    fit_mask = unique_counts > 1
    if np.sum(fit_mask) > 10:  # Ensure we have enough points
        fit_counts_freq = unique_counts[fit_mask]
        fit_frequencies = frequencies[fit_mask]
        
        log_counts_freq = np.log(fit_counts_freq)
        log_frequencies = np.log(fit_frequencies)
        
        # Linear regression
        coeffs_freq = np.polyfit(log_counts_freq, log_frequencies, 1)
        gamma = -coeffs_freq[0]  # Power law exponent for frequency
        log_b = coeffs_freq[1]   # log(scaling constant)
        
        # Plot fitted line
        fit_line_freq = np.exp(log_b) * unique_counts**(-gamma)
        ax2.loglog(unique_counts, fit_line_freq, '--', color=STANDARD_COLORS[6], linewidth=2,
                  label=f'Power Law Fit: γ = {gamma:.2f}')
    
    ax2.set_xlabel('Contract Count (log scale)', fontsize=12)
    ax2.set_ylabel('Number of Deployers (log scale)', fontsize=12)
    ax2.set_title('Deployer Frequency Distribution (Power Law)', fontsize=14, fontweight='bold')
    ax2.grid(True, alpha=0.3)
    ax2.legend()
    
    # Add key statistics as text
    single_deployers = frequencies[unique_counts == 1][0] if 1 in unique_counts else 0
    total_deployers = len(contract_counts)
    single_pct = (single_deployers / total_deployers) * 100
    
    stats_text = f"Single-contract deployers: {single_deployers:,} ({single_pct:.1f}%)\n"
    stats_text += f"Max contracts by one deployer: {contract_counts.iloc[0]:,}\n"
    stats_text += f"Total unique deployers: {total_deployers:,}"
    
    ax2.text(0.05, 0.95, stats_text, transform=ax2.transAxes, fontsize=10,
             verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))
    
    plt.tight_layout()
    plt.show()
    
    # Print power law analysis
    if 'alpha' in locals():
        print(f"\n=== Power Law Analysis ===")
        print(f"Rank-size exponent (α): {alpha:.3f}")
        if 'gamma' in locals():
            print(f"Frequency exponent (γ): {gamma:.3f}")
        print(f"Theoretical relationship: γ = α + 1")
        if 'alpha' in locals() and 'gamma' in locals():
            print(f"Observed relationship: {gamma:.3f} ≈ {alpha + 1:.3f}")
        
        # Interpret the power law
        if alpha < 2:
            print("→ Heavy-tailed distribution: Extreme inequality")
        elif alpha < 3:
            print("→ Scale-free distribution: High inequality")
        else:
            print("→ Light-tailed distribution: Moderate inequality")

# %% Execute Deployer Analysis Visualizations
print("\n=== Creating Deployer Analysis Visualizations ===")
plot_deployer_count_comparison()
plot_contract_count_comparison()
plot_contract_concentration()
plot_deployer_cdf()
plot_deployer_lorenz_curve()
plot_deployer_power_law()

# %% FACTORY ANALYSIS
print("\n" + "="*60)
print("FACTORY ANALYSIS")
print("="*60)

# Load contracts by factory data
print("\n=== Loading Factory Data ===")
contracts_by_factory_df = run_query("SELECT * FROM default.contracts_by_factory")
print(f"Loaded {len(contracts_by_factory_df):,} unique factories")

# %% 
# Sort by contract count (descending) and add calculated fields
contracts_by_factory_df = contracts_by_factory_df.sort_values('count', ascending=False).reset_index(drop=True)
contracts_by_factory_df['slots_per_contract'] = contracts_by_factory_df['sum_total_storage_slots'] / contracts_by_factory_df['count']

print("\n=== Basic Factory Statistics ===")
total_factories = len(contracts_by_factory_df)
total_contracts_from_factories = contracts_by_factory_df['count'].sum()
avg_contracts_per_factory = contracts_by_factory_df['count'].mean()
median_contracts_per_factory = contracts_by_factory_df['count'].median()
max_contracts_by_single_factory = contracts_by_factory_df['count'].max()

print(f"Total unique factories: {total_factories:,}")
print(f"Total contracts from factories: {total_contracts_from_factories:,}")
print(f"Average contracts per factory: {avg_contracts_per_factory:.2f}")
print(f"Median contracts per factory: {median_contracts_per_factory:.0f}")
print(f"Max contracts by single factory: {max_contracts_by_single_factory:,}")

# Factory vs Individual Analysis
print("\n=== Factory vs Individual Contract Analysis ===")

# Categorize factories
individual_factories = contracts_by_factory_df[contracts_by_factory_df['count'] == 1]
multi_contract_factories = contracts_by_factory_df[contracts_by_factory_df['count'] > 1]

print(f"Individual factories (1 contract): {len(individual_factories):,} ({len(individual_factories)/total_factories*100:.1f}%)")
print(f"Multi-contract factories (>1 contract): {len(multi_contract_factories):,} ({len(multi_contract_factories)/total_factories*100:.1f}%)")

# Get non-factory contracts
print("\n=== Loading Non-Factory Contract Data ===")
non_factory_query = """
SELECT 
    c.factory,
    COUNT(*) as contract_count,
    SUM(total_storage_slots) as sum_total_storage_slots,
    quantile(0.5)(lifespan) as avg_q50_contract_lifespan,
    quantile(0.75)(lifespan) as avg_q75_contract_lifespan,
    quantile(0.90)(lifespan) as avg_q90_contract_lifespan,
    quantile(0.95)(lifespan) as avg_q95_contract_lifespan,
    quantile(0.5)(total_storage_slots) as avg_storage_per_contract
FROM default.contracts as c 
WHERE factory = deployer
GROUP BY factory
"""

non_factory_stats = run_query(non_factory_query)
print(f"Non-factory contracts: {non_factory_stats['contract_count'].sum():,}")

# Create comparison summary including non-factory contracts
factory_comparison = pd.DataFrame({
    'factory_count': [len(non_factory_stats), len(individual_factories), len(multi_contract_factories)],
    'total_contracts': [non_factory_stats['contract_count'].sum(), individual_factories['count'].sum(), multi_contract_factories['count'].sum()],
    'total_storage_slots': [non_factory_stats['sum_total_storage_slots'].sum(), 
                           individual_factories['sum_total_storage_slots'].sum(), 
                           multi_contract_factories['sum_total_storage_slots'].sum()],
    'avg_q50_contract_lifespan': [non_factory_stats['avg_q50_contract_lifespan'].mean(),
                             individual_factories['q50_lifespan'].mean(), 
                             multi_contract_factories['q50_lifespan'].mean()],
    'avg_q75_contract_lifespan': [non_factory_stats['avg_q75_contract_lifespan'].mean(),
                               individual_factories['q75_lifespan'].mean(),
                               multi_contract_factories['q75_lifespan'].mean()],
    'avg_q90_contract_lifespan': [non_factory_stats['avg_q90_contract_lifespan'].mean(),
                               individual_factories['q90_lifespan'].mean(),
                               multi_contract_factories['q90_lifespan'].mean()],
    'avg_q95_contract_lifespan': [non_factory_stats['avg_q95_contract_lifespan'].mean(),
                               individual_factories['q95_lifespan'].mean(),
                               multi_contract_factories['q95_lifespan'].mean()],
    'avg_storage_per_contract': [non_factory_stats['avg_storage_per_contract'].mean(),
                               individual_factories['slots_per_contract'].mean(),
                               multi_contract_factories['slots_per_contract'].mean()]
}, index=['Non-Factory', 'Individual', 'Multi'])

print("\n=== Factory Comparison Summary ===")
print(factory_comparison.round(2))

# Top factories analysis
print(f"\n=== Top Factories by Contract Count ===")
top_ns = [1, 2, 5, 20, 100]
total_contracts_all_factories = contracts_by_factory_df['count'].sum()

for top_n in top_ns:
    top_n_factories = contracts_by_factory_df.head(top_n)
    contracts_by_top_n = top_n_factories['count'].sum()
    percentage = (contracts_by_top_n / total_contracts_all_factories) * 100
    
    print(f"Top {top_n} factor{'ies' if top_n > 1 else 'y'}: {contracts_by_top_n:,} contracts ({percentage:.2f}%)")

# Top 20 factories details
print(f"\n=== Top 20 Factories Details ===")
top_20_factories = contracts_by_factory_df.head(20)[['factory', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract']]
print(top_20_factories)

# %% Factory Analysis Visualizations
def plot_factory_count_distribution():
    """Plot factory count distribution: Non Factory vs Individual vs Multi as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    # Get factory counts from the factory_comparison dataframe
    non_factory_count = factory_comparison.loc['Non-Factory', 'factory_count']
    individual_count = factory_comparison.loc['Individual', 'factory_count']
    multi_count = factory_comparison.loc['Multi', 'factory_count']
    
    factory_counts = [non_factory_count, individual_count, multi_count]
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[0], STANDARD_COLORS[4]]  # Orange-red, Dark blue-gray, Blue
    labels = ['Non-Factory', 'Individual', 'Multi']
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(factory_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values - with smart positioning
    labels_data = list(zip(wedges, factory_counts, labels))
    
    for i, (wedge, count, label) in enumerate(labels_data):
        percentage = count / sum(factory_counts) * 100
        angle = (wedge.theta1 + wedge.theta2) / 2
        x = np.cos(np.radians(angle))
        y = np.sin(np.radians(angle))
        
        # Smart positioning for small segments to avoid overlap
        if label == 'Individual':
            # Position Individual label further out and slightly adjusted
            label_x = x * 2.0
            label_y = y * 2.0 + 0.3  # Offset upward
        elif label == 'Multi':
            # Position Multi label further out and slightly adjusted
            label_x = x * 2.0
            label_y = y * 2.0 - 0.3  # Offset downward
        else:
            # Non-Factory (large segment) - normal positioning
            label_x = x * 1.6
            label_y = y * 1.6
        
        # Arrow and label
        ax.annotate('', xy=(x*0.7, y*0.7), xytext=(label_x, label_y),
                    arrowprops=dict(arrowstyle='-', color='black', lw=1))
        label_text = f'$\\bf{{{label.replace("_", " ")}}}$\n{int(count):,} ({percentage:.1f}%)'
        ax.text(label_x, label_y, label_text, ha='center', va='center', fontsize=11,
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Factory Count: Non-Factory vs. Individual vs. Multi', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2.5, 2.5)
    
    # Add total legend in top right corner
    total_factories = sum(factory_counts)
    ax.text(2.3, 2.3, f'Total: {total_factories:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2.5), 5, 5, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_factory_contract_distribution():
    """Plot contract distribution: Non Factory vs Individual vs Multi as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    # Get contract counts from the factory_comparison dataframe
    non_factory_contracts = factory_comparison.loc['Non-Factory', 'total_contracts']
    individual_contracts = factory_comparison.loc['Individual', 'total_contracts']
    multi_contracts = factory_comparison.loc['Multi', 'total_contracts']
    
    contract_counts = [non_factory_contracts, individual_contracts, multi_contracts]
    colors = [STANDARD_COLORS[6], STANDARD_COLORS[0], STANDARD_COLORS[4]]  # Orange-red, Dark blue-gray, Blue
    labels = ['Non-Factory', 'Individual', 'Multi']
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(contract_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, contract_counts, labels))
    
    for i, (wedge, count, label) in enumerate(labels_data):
        percentage = count / sum(contract_counts) * 100
        angle = (wedge.theta1 + wedge.theta2) / 2
        x = np.cos(np.radians(angle))
        y = np.sin(np.radians(angle))
        
        # Arrow and label
        ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                    arrowprops=dict(arrowstyle='-', color='black', lw=1))
        label_text = f'$\\bf{{{label.replace("_", " ")}}}$\n{int(count):,} ({percentage:.1f}%)'
        ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Contract Count: Non-Factory vs. Individual vs. Multi', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_contracts = sum(contract_counts)
    ax.text(2.3, 1.8, f'Total: {total_contracts:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_multi_factory_distribution_cdf():
    """Plot multi-contract factory distribution as CDF"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get the contract counts and sort them
    contract_counts = multi_contract_factories['count'].sort_values()
    n_factories = len(contract_counts)
    
    # Calculate cumulative proportions
    cumulative_proportions = np.arange(1, n_factories + 1) / n_factories
    
    # Plot CDF
    ax.plot(contract_counts, cumulative_proportions, color=STANDARD_COLORS[4], linewidth=2)
    
    # Customize the chart
    ax.set_xlabel('Contract Count (log scale)', fontsize=12)
    ax.set_ylabel('Cumulative Proportion of Factories', fontsize=12)
    ax.set_title('Cumulative Distribution of Contracts per Factory', fontsize=14, fontweight='bold')
    ax.set_xscale('log')  # Use log scale for x-axis to handle wide range
    
    # Set y-axis to show percentages from 0 to 100%
    ax.set_ylim(0, 1)
    ax.set_yticks([0, 0.25, 0.5, 0.75, 0.9, 0.95, 1.0])
    ax.set_yticklabels(['0%', '25%', '50%', '75%', '90%', '95%', '100%'])
    
    # Add some key percentile markers with better positioning
    percentiles = [0.5, 0.9, 0.95, 0.99]
    label_positions = [0.45, 0.85, 0.88, 0.92]  # Staggered y positions to avoid overlap
    
    for i, p in enumerate(percentiles):
        value = contract_counts.quantile(p)
        ax.axvline(x=value, color='red', linestyle='--', alpha=0.5)
        
        # Position labels at different heights to avoid overlap
        y_pos = label_positions[i]
        ax.text(value, y_pos, f'{p*100:.0f}%\n({value:.0f})', 
               ha='center', va='center', fontsize=9, 
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='red', alpha=0.9))
    
    plt.tight_layout()
    plt.show()

def plot_multi_factory_distribution_inverse_cdf():
    """Plot inverse CDF for multi-contract factory distribution showing percentile vs contract count"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get the contract counts and sort them
    contract_counts = multi_contract_factories['count'].sort_values()
    n_factories = len(contract_counts)
    
    # Calculate percentiles (0 to 100)
    percentiles = np.arange(1, n_factories + 1) / n_factories * 100
    
    # Plot inverse CDF (percentile vs contract count)
    ax.plot(percentiles, contract_counts, color=STANDARD_COLORS[4], linewidth=2)
    
    # Customize the chart
    ax.set_xlabel('Percentile (%)', fontsize=12)
    ax.set_ylabel('Contract Count (log scale)', fontsize=12)
    ax.set_title('Factory Percentiles: Contract Count Distribution', fontsize=14, fontweight='bold')
    ax.set_yscale('log')  # Use log scale for y-axis to handle wide range
    
    # Set x-axis to show key percentiles
    ax.set_xlim(0, 100)
    ax.set_xticks([0, 25, 50, 75, 90, 95, 100])
    ax.set_xticklabels(['0%', '25%', '50%', '75%', '90%', '95%', '100%'])
    
    # Add some key percentile markers with values
    key_percentiles = [50, 90, 95, 99]
    label_x_positions = [45, 85, 88, 92]  # Staggered x positions to avoid overlap
    
    for i, p in enumerate(key_percentiles):
        value = contract_counts.quantile(p/100)
        ax.axhline(y=value, color='red', linestyle='--', alpha=0.5)
        
        # Position labels at different x positions to avoid overlap
        x_pos = label_x_positions[i]
        ax.text(x_pos, value, f'{p}%\n({value:.0f})', 
               ha='center', va='center', fontsize=9, 
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='red', alpha=0.9))
    
    plt.tight_layout()
    plt.show()

def plot_factory_lorenz_curve():
    """Plot Lorenz curve showing concentration of contract deployment among factories"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get contract counts for all multi-contract factories, sorted ascending
    contract_counts = multi_contract_factories['count'].sort_values().reset_index(drop=True)
    n_factories = len(contract_counts)
    total_contracts = contract_counts.sum()
    
    # Calculate cumulative proportions (starting from 0)
    cumulative_factories = np.concatenate([[0], np.arange(1, n_factories + 1) / n_factories * 100])
    cumulative_contracts = np.concatenate([[0], contract_counts.cumsum() / total_contracts * 100])
    
    # Plot Lorenz curve
    ax.plot(cumulative_factories, cumulative_contracts, color=STANDARD_COLORS[4], linewidth=3, label='Lorenz Curve')
    
    # Plot line of perfect equality (45-degree line)
    ax.plot([0, 100], [0, 100], color='black', linestyle='--', linewidth=2, alpha=0.7, label='Perfect Equality')
    
    # Fill area between curves to show inequality
    ax.fill_between(cumulative_factories, cumulative_contracts, cumulative_factories, 
                    alpha=0.3, color=STANDARD_COLORS[4], label='Inequality Area')
    
    # Customize the chart
    ax.set_xlabel('Cumulative % of Factories (Ranked by Contract Count)', fontsize=12)
    ax.set_ylabel('Cumulative % of Contracts Deployed', fontsize=12)
    ax.set_title('Contract Deployment Concentration Among Factories', fontsize=14, fontweight='bold')
    ax.legend(fontsize=11, loc='upper center')
    
    # Set axis limits and ticks
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 100)
    ax.set_xticks([0, 20, 40, 60, 80, 100])
    ax.set_yticks([0, 20, 40, 60, 80, 100])
    ax.set_xticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    ax.set_yticklabels(['0%', '20%', '40%', '60%', '80%', '100%'])
    
    # Calculate Gini coefficient properly
    # Gini = (Area between line of equality and Lorenz curve) / (Area under line of equality)
    # Using trapezoidal rule for numerical integration
    area_under_lorenz = np.trapz(cumulative_contracts, cumulative_factories) / 100  # Normalize
    area_under_equality = 50  # Triangle area under 45-degree line (0.5 * 100 * 100 / 100)
    gini_coefficient = (area_under_equality - area_under_lorenz) / area_under_equality
    
    # Add Gini coefficient as text
    ax.text(0.05, 0.85, f'Gini Coefficient: {gini_coefficient:.3f}', 
           transform=ax.transAxes, fontsize=12, fontweight='bold',
           bbox=dict(boxstyle='round,pad=0.5', facecolor='white', edgecolor='black', alpha=0.9))
    
    # Add interpretation text
    interpretation = "Gini = 0: Perfect equality\nGini = 1: Maximum inequality\nCurve further from diagonal = more inequality"
    ax.text(0.05, 0.90, interpretation, transform=ax.transAxes, fontsize=10, color='white',
           bbox=dict(boxstyle='round,pad=0.3', facecolor=STANDARD_COLORS[0], alpha=0.8))
    
    # Add key points with better positioning
    key_percentages = [50, 95]
    colors = [STANDARD_COLORS[0], STANDARD_COLORS[0]]
    
    for i, p in enumerate(key_percentages):
        # Find the closest index for this percentile
        idx = int(p / 100 * n_factories)
        if idx < len(cumulative_contracts) - 1:  # -1 because we added a 0 at the beginning
            x_val = cumulative_factories[idx]
            y_val = cumulative_contracts[idx]
            
            ax.plot(x_val, y_val, 'o', color=colors[i], markersize=8, markeredgecolor='black', markeredgewidth=1)
            
            # Position annotations to avoid overlap
            if p <= 80:
                xytext = (x_val + 10, y_val + 10)
                ha = 'left'
            else:
                xytext = (x_val - 10, y_val + 10)
                ha = 'right'
                
            ax.annotate(f'{p}% of factories\n{y_val:.1f}% of contracts', 
                       xy=(x_val, y_val), xytext=xytext,
                       arrowprops=dict(arrowstyle='->', color=colors[i], alpha=0.7),
                       fontsize=9, ha=ha, va='center',
                       bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=colors[i], alpha=0.9))
    
    plt.tight_layout()
    plt.show()

# Execute factory visualizations
print("\n=== Creating Factory Analysis Visualizations ===")
plot_factory_count_distribution()
plot_factory_contract_distribution()
plot_multi_factory_distribution_cdf()
plot_multi_factory_distribution_inverse_cdf()
plot_factory_lorenz_curve()

# %% ###### 2. CONTRACT SIZE ANALYSIS ######
print("\n" + "="*50)
print("2. CONTRACT SIZE ANALYSIS")
print("="*50)

# Contract size analysis
print("\n=== Contract Size Analysis ===")
contract_size_df = get_contract_size_analysis()
print("Contract Size Category Analysis Results:")
print(contract_size_df)

print("\n" + "="*50)
print("LIFESPAN DISTRIBUTION BY SIZE CATEGORY")
print("="*50)

print("\n=== Creating Contract Size Analysis Plot ===")
plot_contract_size_stacked_bar(contract_size_df)

# %% Contract storage usage analysis
print("\n=== Contract Storage Usage Analysis ===")
storage_usage_df = get_contracts_storage_usage()
print(f"Contracts with storage slots: {storage_usage_df['contracts_with_storage_slots'].values[0]:,}")
print(f"Contracts without storage slots: {storage_usage_df['contracts_without_storage_slots'].values[0]:,}")

total_contracts_storage = storage_usage_df['count'].values[0]
with_storage = storage_usage_df['contracts_with_storage_slots'].values[0]
without_storage = storage_usage_df['contracts_without_storage_slots'].values[0]

print(f"Percentage with storage: {with_storage/total_contracts_storage*100:.2f}%")
print(f"Percentage without storage: {without_storage/total_contracts_storage*100:.2f}%")

# %% Storage Usage Analysis (Similar to Deployer/Factory Analysis)
print("\n" + "="*60)
print("STORAGE USAGE PATTERN ANALYSIS")
print("="*60)

# Categorize contracts by storage usage
print("\n=== Storage Usage Categorization ===")
contracts_with_storage = run_query("SELECT * FROM default.contracts WHERE total_storage_slots > 0")
contracts_without_storage = run_query("SELECT * FROM default.contracts WHERE total_storage_slots = 0 OR total_storage_slots IS NULL")

print(f"Contracts with storage slots: {len(contracts_with_storage):,}")
print(f"Contracts without storage slots: {len(contracts_without_storage):,}")
print(f"Total contracts: {len(contracts_with_storage) + len(contracts_without_storage):,}")

# %% Create comparison summary
storage_comparison = pd.DataFrame({
    'category_count': [1, 1],  # Just counting categories, not individual entities
    'total_contracts': [len(contracts_with_storage), len(contracts_without_storage)],
    'avg_q50_contract_lifespan': [
        contracts_with_storage['lifespan'].median() if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['lifespan'].median() if len(contracts_without_storage) > 0 else 0
    ],
    'avg_q75_contract_lifespan': [
        contracts_with_storage['lifespan'].quantile(0.75) if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['lifespan'].quantile(0.75) if len(contracts_without_storage) > 0 else 0
    ],
    'avg_q90_contract_lifespan': [
        contracts_with_storage['lifespan'].quantile(0.90) if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['lifespan'].quantile(0.90) if len(contracts_without_storage) > 0 else 0
    ],
    'avg_q95_contract_lifespan': [
        contracts_with_storage['lifespan'].quantile(0.95) if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['lifespan'].quantile(0.95) if len(contracts_without_storage) > 0 else 0
    ],
    'avg_q99_contract_lifespan': [
        contracts_with_storage['lifespan'].quantile(0.99) if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['lifespan'].quantile(0.99) if len(contracts_without_storage) > 0 else 0
    ],
    'zero_lifespan_count': [
        len(contracts_with_storage[contracts_with_storage['lifespan'] == 0]) if len(contracts_with_storage) > 0 else 0,
        len(contracts_without_storage[contracts_without_storage['lifespan'] == 0]) if len(contracts_without_storage) > 0 else 0
    ],
    'zero_lifespan_percentage': [
        (len(contracts_with_storage[contracts_with_storage['lifespan'] == 0]) / len(contracts_with_storage) * 100) if len(contracts_with_storage) > 0 else 0,
        (len(contracts_without_storage[contracts_without_storage['lifespan'] == 0]) / len(contracts_without_storage) * 100) if len(contracts_without_storage) > 0 else 0
    ],
    'avg_code_size': [
        contracts_with_storage['n_code_bytes'].mean() if len(contracts_with_storage) > 0 else 0,
        contracts_without_storage['n_code_bytes'].mean() if len(contracts_without_storage) > 0 else 0
    ]
}, index=['Stateful', 'Stateless'])

print("\n=== Storage Usage Comparison Summary ===")
print(storage_comparison.round(2))

# Storage distribution analysis
print(f"\n=== Storage Distribution Analysis ===")
if len(contracts_with_storage) > 0:
    print("Contracts WITH Storage Slots:")
    print(f"  Average storage slots per contract: {contracts_with_storage['total_storage_slots'].mean():.1f}")
    print(f"  Median storage slots per contract: {contracts_with_storage['total_storage_slots'].median():.0f}")
    print(f"  Max storage slots by single contract: {contracts_with_storage['total_storage_slots'].max():,}")
    print(f"  Total storage slots: {contracts_with_storage['total_storage_slots'].sum():,}")

# Contract size distribution by storage usage
print(f"\n=== Contract Size Distribution by Storage Usage ===")
if len(contracts_with_storage) > 0:
    with_storage_size_dist = contracts_with_storage.groupby('size_category').size() if 'size_category' in contracts_with_storage.columns else None
    if with_storage_size_dist is not None:
        print("Contracts WITH Storage - Size Distribution:")
        for category, count in with_storage_size_dist.items():
            print(f"  {category}: {count:,} ({count/len(contracts_with_storage)*100:.1f}%)")

if len(contracts_without_storage) > 0:
    without_storage_size_dist = contracts_without_storage.groupby('size_category').size() if 'size_category' in contracts_without_storage.columns else None
    if without_storage_size_dist is not None:
        print("\nContracts WITHOUT Storage - Size Distribution:")
        for category, count in without_storage_size_dist.items():
            print(f"  {category}: {count:,} ({count/len(contracts_without_storage)*100:.1f}%)")

# %% Storage Usage Visualizations
def plot_storage_usage_comparison():
    """Plot storage usage comparison as donut chart"""
    fig, ax = plt.subplots(figsize=(8, 8))
    
    storage_counts = [len(contracts_with_storage), len(contracts_without_storage)]
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]  # Blue, Orange-red
    labels = ['Stateful', 'Stateless']
    
    # Create donut chart with percentages and values
    wedges, texts = ax.pie(storage_counts, labels=None, 
                          colors=colors, autopct=None, startangle=90, wedgeprops=dict(width=0.5, edgecolor='white', linewidth=2))
    
    # Add clean labels with category names and values
    labels_data = list(zip(wedges, storage_counts, labels))
    
    for i, (wedge, count, label) in enumerate(labels_data):
        percentage = count / sum(storage_counts) * 100
        angle = (wedge.theta1 + wedge.theta2) / 2
        x = np.cos(np.radians(angle))
        y = np.sin(np.radians(angle))
        
        # Arrow and label
        ax.annotate('', xy=(x*0.7, y*0.7), xytext=(x*1.3, y*1.3),
                    arrowprops=dict(arrowstyle='-', color='black', lw=1))
        label_text = f'$\\bf{{{label.replace("_", " ")}}}$\n{int(count):,} ({percentage:.1f}%)'
        ax.text(x*1.6, y*1.6, label_text, ha='center', va='center', fontsize=11,
               bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor='none'))
    
    ax.set_title('Contract Count: Stateful vs. Stateless', fontsize=14, fontweight='bold')
    ax.set_xlim(-2.5, 2.5)
    ax.set_ylim(-2, 2)
    
    # Add total legend in top right corner
    total_contracts = sum(storage_counts)
    ax.text(2.3, 1.8, f'Total: {total_contracts:,}', fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='lightgray', edgecolor='black', alpha=0.8),
            ha='right', va='top')
    
    # Add black frame around the chart
    from matplotlib.patches import Rectangle
    frame = Rectangle((-2.5, -2), 5, 4, linewidth=1.5, edgecolor='black', facecolor='none')
    ax.add_patch(frame)
    
    plt.tight_layout()
    plt.show()

def plot_storage_usage_boxplot():
    """Plot box plot for storage usage showing activity span distribution (non-zero only)"""
    fig, ax = plt.subplots(figsize=(12, 8))
    
    # Get activity span data for both categories (non-zero only)
    with_storage_lifespans = contracts_with_storage[contracts_with_storage['lifespan'] > 0]['lifespan']
    without_storage_lifespans = contracts_without_storage[contracts_without_storage['lifespan'] > 0]['lifespan']
    
    # Prepare data for box plot
    box_data = []
    labels = []
    
    if len(with_storage_lifespans) > 0:
        box_data.append(with_storage_lifespans.values)
        labels.append(f'Stateful\n(n={len(with_storage_lifespans):,})')
    
    if len(without_storage_lifespans) > 0:
        box_data.append(without_storage_lifespans.values)
        labels.append(f'Stateless\n(n={len(without_storage_lifespans):,})')
    
    # Create box plot
    bp = ax.boxplot(box_data, labels=labels, patch_artist=True, showfliers=False)
    
    # Color the boxes using standard colors
    colors = [STANDARD_COLORS[4], STANDARD_COLORS[6]]  # Blue, Orange-red
    for i, patch in enumerate(bp['boxes']):
        if i < len(colors):
            patch.set_facecolor(colors[i])
            patch.set_alpha(0.7)
    
    # Set median line color to black
    for median in bp['medians']:
        median.set_color('black')
        median.set_linewidth(2)
    
    # Customize other box plot elements
    for element in ['whiskers', 'fliers', 'caps']:
        plt.setp(bp[element], color=STANDARD_COLORS[0])  # Dark blue-gray
    
    ax.set_ylabel('Activity Span (blocks, log scale)', fontsize=12)
    ax.set_xlabel('Storage Usage Category', fontsize=12)
    ax.set_title('Contract Non-Zero Activity Span Distribution by Storage Usage', fontsize=14, fontweight='bold')
    ax.set_yscale('log')
    ax.grid(True, alpha=0.3, axis='y')
    
    plt.tight_layout()
    plt.show()

def print_storage_nonzero_summary():
    """Print summary statistics for non-zero activity spans by storage usage"""
    print("\n" + "="*70)
    print("NON-ZERO ACTIVITY SPAN SUMMARY BY STORAGE USAGE")
    print("="*70)
    
    # Get non-zero data for both categories
    stateful_nonzero = contracts_with_storage[contracts_with_storage['lifespan'] > 0]['lifespan']
    stateless_nonzero = contracts_without_storage[contracts_without_storage['lifespan'] > 0]['lifespan']
    
    # Create detailed summary
    if len(stateful_nonzero) > 0 and len(stateless_nonzero) > 0:
        nonzero_summary = pd.DataFrame({
            'contract_count': [len(stateful_nonzero), len(stateless_nonzero)],
            'percentage_of_total': [
                len(stateful_nonzero) / len(contracts_with_storage) * 100,
                len(stateless_nonzero) / len(contracts_without_storage) * 100
            ],
            'min_lifespan': [stateful_nonzero.min(), stateless_nonzero.min()],
            'q25_lifespan': [stateful_nonzero.quantile(0.25), stateless_nonzero.quantile(0.25)],
            'q50_lifespan': [stateful_nonzero.quantile(0.50), stateless_nonzero.quantile(0.50)],
            'q75_lifespan': [stateful_nonzero.quantile(0.75), stateless_nonzero.quantile(0.75)],
            'q90_lifespan': [stateful_nonzero.quantile(0.90), stateless_nonzero.quantile(0.90)],
            'q95_lifespan': [stateful_nonzero.quantile(0.95), stateless_nonzero.quantile(0.95)],
            'q99_lifespan': [stateful_nonzero.quantile(0.99), stateless_nonzero.quantile(0.99)],
            'max_lifespan': [stateful_nonzero.max(), stateless_nonzero.max()],
            'mean_lifespan': [stateful_nonzero.mean(), stateless_nonzero.mean()],
            'std_lifespan': [stateful_nonzero.std(), stateless_nonzero.std()]
        }, index=['Stateful', 'Stateless'])
        
        print("\nNon-Zero Activity Span Statistics:")
        print(nonzero_summary.round(0))
        
        # Calculate and display key insights
        print(f"\n=== Key Insights (Non-Zero Activity Spans Only) ===")
        stateful_median = nonzero_summary.loc['Stateful', 'q50_lifespan']
        stateless_median = nonzero_summary.loc['Stateless', 'q50_lifespan']
        
        if stateful_median > stateless_median:
            ratio = stateful_median / stateless_median
            print(f"• Stateful contracts have {ratio:.1f}x longer median activity span")
        else:
            ratio = stateless_median / stateful_median
            print(f"• Stateless contracts have {ratio:.1f}x longer median activity span")
        
        # Compare success rates (non-zero percentage)
        stateful_success = nonzero_summary.loc['Stateful', 'percentage_of_total']
        stateless_success = nonzero_summary.loc['Stateless', 'percentage_of_total']
        
        print(f"• Stateful contracts non-zero rate: {stateful_success:.1f}%")
        print(f"• Stateless contracts non-zero rate: {stateless_success:.1f}%")
        
        # Compare Q90 values
        stateful_q90 = nonzero_summary.loc['Stateful', 'q90_lifespan']
        stateless_q90 = nonzero_summary.loc['Stateless', 'q90_lifespan']
        
        print(f"• Top 10% stateful contracts: >{stateful_q90:,.0f} blocks")
        print(f"• Top 10% stateless contracts: >{stateless_q90:,.0f} blocks")
        
        # Convert to approximate years (assuming 12 seconds per block)
        blocks_per_year = 2628700  # Approximate blocks per year
        
        print(f"\n=== Activity Span in Years (Approximate) ===")
        print(f"• Stateful median: {stateful_median/blocks_per_year:.2f} years")
        print(f"• Stateless median: {stateless_median/blocks_per_year:.2f} years")
        print(f"• Stateful Q90: {stateful_q90/blocks_per_year:.2f} years")
        print(f"• Stateless Q90: {stateless_q90/blocks_per_year:.2f} years")

def print_storage_concentration_analysis():
    """Print storage slot concentration analysis for top N contracts"""
    print("\n" + "="*70)
    print("STORAGE SLOT CONCENTRATION ANALYSIS")
    print("="*70)
    
    if len(contracts_with_storage) > 0:
        # Sort contracts by storage slots (descending)
        contracts_sorted = contracts_with_storage.sort_values('total_storage_slots', ascending=False).reset_index(drop=True)
        total_slots = contracts_sorted['total_storage_slots'].sum()
        total_contracts = len(contracts_sorted)
        
        print(f"Total contracts with storage: {total_contracts:,}")
        print(f"Total storage slots: {total_slots:,}")
        
        # Define top N values to analyze
        top_ns = [1, 5, 10, 50, 100, 500, 1000]
        
        print(f"\n=== Storage Slot Concentration by Top N Contracts ===")
        concentration_results = []
        
        for top_n in top_ns:
            if top_n <= total_contracts:
                top_n_contracts = contracts_sorted.head(top_n)
                slots_by_top_n = top_n_contracts['total_storage_slots'].sum()
                percentage = (slots_by_top_n / total_slots) * 100
                
                concentration_results.append({
                    'top_n': top_n,
                    'storage_slots': slots_by_top_n,
                    'percentage': percentage,
                    'contracts_percentage': (top_n / total_contracts) * 100
                })
                
                print(f"Top {top_n:>4} contracts: {slots_by_top_n:>12,} slots ({percentage:>5.2f}%) - {top_n/total_contracts*100:>5.3f}% of contracts")
        
        # Create DataFrame for further analysis
        concentration_df = pd.DataFrame(concentration_results)
        
        print(f"\n=== Key Concentration Insights ===")
        if len(concentration_df) > 0:
            # Top 1 contract
            top_1_pct = concentration_df[concentration_df['top_n'] == 1]['percentage'].iloc[0]
            print(f"• Single largest contract controls {top_1_pct:.2f}% of all storage slots")
            
            # Top 10 vs Top 100
            if 10 in concentration_df['top_n'].values and 100 in concentration_df['top_n'].values:
                top_10_pct = concentration_df[concentration_df['top_n'] == 10]['percentage'].iloc[0]
                top_100_pct = concentration_df[concentration_df['top_n'] == 100]['percentage'].iloc[0]
                print(f"• Top 10 contracts control {top_10_pct:.2f}% of storage slots")
                print(f"• Top 100 contracts control {top_100_pct:.2f}% of storage slots")
            
            # Top 1000 if available
            if 1000 in concentration_df['top_n'].values:
                top_1000_pct = concentration_df[concentration_df['top_n'] == 1000]['percentage'].iloc[0]
                top_1000_contracts_pct = concentration_df[concentration_df['top_n'] == 1000]['contracts_percentage'].iloc[0]
                print(f"• Top 1,000 contracts ({top_1000_contracts_pct:.3f}% of all contracts) control {top_1000_pct:.2f}% of storage slots")
        
        # Show details of top contracts
        print(f"\n=== Top 10 Storage-Heavy Contracts ===")
        top_10_details = contracts_sorted.head(10)[['address', 'total_storage_slots', 'lifespan', 'n_code_bytes']]
        top_10_details['storage_percentage'] = (top_10_details['total_storage_slots'] / total_slots * 100)
        top_10_details['cumulative_percentage'] = top_10_details['storage_percentage'].cumsum()
        
        print(top_10_details.round(3))
        
        # Calculate concentration ratios
        print(f"\n=== Concentration Ratios ===")
        if len(concentration_df) >= 4:  # Ensure we have enough data points
            # 80/20 rule check
            contracts_for_80pct = None
            for _, row in concentration_df.iterrows():
                if row['percentage'] >= 80:
                    contracts_for_80pct = row['top_n']
                    contracts_for_80pct_percentage = row['contracts_percentage']
                    break
            
            if contracts_for_80pct:
                print(f"• {contracts_for_80pct:,} contracts ({contracts_for_80pct_percentage:.3f}%) control 80%+ of storage slots")
            else:
                print("• No single group of top contracts controls 80% of storage slots")
            
            # Pareto analysis
            if 500 in concentration_df['top_n'].values:
                top_500_pct = concentration_df[concentration_df['top_n'] == 500]['percentage'].iloc[0]
                top_500_contracts_pct = concentration_df[concentration_df['top_n'] == 500]['contracts_percentage'].iloc[0]
                
                if top_500_pct >= 50:
                    print(f"• Top 500 contracts ({top_500_contracts_pct:.3f}%) control majority ({top_500_pct:.1f}%) of storage slots")
    
    else:
        print("No contracts with storage slots found.")

def plot_storage_concentration():
    """Plot storage slot concentration analysis"""
    if len(contracts_with_storage) > 0:
        fig, ax = plt.subplots(figsize=(12, 8))
        
        # Sort contracts by storage slots (descending)
        contracts_sorted = contracts_with_storage.sort_values('total_storage_slots', ascending=False).reset_index(drop=True)
        total_slots = contracts_sorted['total_storage_slots'].sum()
        
        # Calculate cumulative storage
        contracts_sorted['cumulative_slots'] = contracts_sorted['total_storage_slots'].cumsum()
        contracts_sorted['cumulative_slots_pct'] = (contracts_sorted['cumulative_slots'] / total_slots * 100)
        contracts_sorted['cumulative_contracts_pct'] = (np.arange(1, len(contracts_sorted) + 1) / len(contracts_sorted) * 100)
        
        # Plot Lorenz curve for storage concentration
        ax.plot(contracts_sorted['cumulative_contracts_pct'], contracts_sorted['cumulative_slots_pct'], 
               color=STANDARD_COLORS[4], linewidth=3, label='Lorenz Curve')
        
        # Plot line of perfect equality
        ax.plot([0, 100], [0, 100], color='black', linestyle='--', linewidth=2, alpha=0.7, label='Perfect Equality')
        
        # Fill area between curves
        ax.fill_between(contracts_sorted['cumulative_contracts_pct'], contracts_sorted['cumulative_slots_pct'], 
                       contracts_sorted['cumulative_contracts_pct'], alpha=0.3, color=STANDARD_COLORS[4], label='Inequality Area')
        
        ax.set_xlabel('Cumulative % of Contracts (Ranked by Storage Slots)', fontsize=12)
        ax.set_ylabel('Cumulative % of Storage Slots', fontsize=12)
        ax.set_title('Storage Slot Concentration Among Contracts', fontsize=14, fontweight='bold')
        ax.legend(fontsize=11, loc='upper center')
        ax.set_xlim(0, 100)
        ax.set_ylim(0, 100)
        ax.grid(True, alpha=0.3)
        
        # Calculate and display Gini coefficient
        # The issue is that we need to sort contracts in ascending order of storage slots for proper Lorenz curve
        # Re-sort contracts by storage slots in ascending order
        contracts_sorted_asc = contracts_with_storage.sort_values('total_storage_slots', ascending=True).reset_index(drop=True)
        total_slots = contracts_sorted_asc['total_storage_slots'].sum()
        n_contracts = len(contracts_sorted_asc)
        
        # Calculate cumulative proportions properly for Lorenz curve
        cumulative_contracts_pct = np.concatenate([[0], np.arange(1, n_contracts + 1) / n_contracts * 100])
        cumulative_slots_pct = np.concatenate([[0], contracts_sorted_asc['total_storage_slots'].cumsum() / total_slots * 100])
        
        # Update the plot to use the correct ascending order data
        ax.clear()
        ax.plot(cumulative_contracts_pct, cumulative_slots_pct, 
               color=STANDARD_COLORS[4], linewidth=3, label='Lorenz Curve')
        
        # Plot line of perfect equality
        ax.plot([0, 100], [0, 100], color='black', linestyle='--', linewidth=2, alpha=0.7, label='Perfect Equality')
        
        # Fill area between curves
        ax.fill_between(cumulative_contracts_pct, cumulative_slots_pct, 
                       cumulative_contracts_pct, alpha=0.3, color=STANDARD_COLORS[4], label='Inequality Area')
        
        # Re-add chart customization
        ax.set_xlabel('Cumulative % of Contracts (Ranked by Storage Slots)', fontsize=12)
        ax.set_ylabel('Cumulative % of Storage Slots', fontsize=12)
        ax.set_title('Storage Slot Concentration Among Contracts', fontsize=14, fontweight='bold')
        ax.legend(fontsize=11, loc='upper center')
        ax.set_xlim(0, 100)
        ax.set_ylim(0, 100)
        ax.grid(True, alpha=0.3)
        
        # Normalize to 0-1 scale for Gini calculation
        x_norm = cumulative_contracts_pct / 100
        y_norm = cumulative_slots_pct / 100
        
        # Calculate Gini coefficient properly
        # Gini = 2 * (Area between line of equality and Lorenz curve) / (Area under line of equality)
        area_under_lorenz = np.trapz(y_norm, x_norm)
        area_under_equality = 0.5  # Area under 45-degree line from 0 to 1
        gini_coefficient = 2 * (area_under_equality - area_under_lorenz)
        
        # Add Gini coefficient as text
        ax.text(0.05, 0.85, f'Gini Coefficient: {gini_coefficient:.3f}', 
            transform=ax.transAxes, fontsize=12, fontweight='bold',
            bbox=dict(boxstyle='round,pad=0.5', facecolor='white', edgecolor='black', alpha=0.9))
        
        # Add interpretation text
        interpretation = "Gini = 0: Perfect equality\nGini = 1: Maximum inequality\nCurve further from diagonal = more inequality"
        ax.text(0.05, 0.90, interpretation, transform=ax.transAxes, fontsize=10, color='white',
            bbox=dict(boxstyle='round,pad=0.3', facecolor=STANDARD_COLORS[0], alpha=0.8))
        
        # Add key points with better positioning
        key_percentages = [50, 99]
        colors = [STANDARD_COLORS[4], STANDARD_COLORS[4]]
        
        for i, p in enumerate(key_percentages):
            # Find the closest index for this percentile
            idx = int(p / 100 * n_contracts)
            if idx < len(cumulative_contracts_pct) - 1:  # -1 because we added a 0 at the beginning
                x_val = cumulative_contracts_pct[idx]
                y_val = cumulative_slots_pct[idx]
                
                ax.plot(x_val, y_val, 'o', color=colors[i], markersize=8, markeredgecolor='black', markeredgewidth=1)
                
                # Position annotations to avoid overlap
                if p <= 80:
                    xytext = (x_val + 10, y_val + 10)
                    ha = 'left'
                else:
                    xytext = (x_val - 10, y_val + 10)
                    ha = 'right'
                    
                ax.annotate(f'{p}% of contracts\n{y_val:.1f}% of storage slots', 
                           xy=(x_val, y_val), xytext=xytext,
                           arrowprops=dict(arrowstyle='->', color=colors[i], alpha=0.7),
                           fontsize=9, ha=ha, va='center',
                           bbox=dict(boxstyle='round,pad=0.3', facecolor='white', edgecolor=colors[i], alpha=0.9))
        
        plt.tight_layout()
        plt.show()

# Execute storage usage visualizations
print("\n=== Creating Storage Usage Analysis Visualizations ===")
plot_storage_usage_comparison()
plot_storage_usage_boxplot()
print_storage_nonzero_summary()
print_storage_concentration_analysis()
plot_storage_concentration()

# %% Plot storage usage donut chart
print("\n=== Creating Storage Usage Donut Chart ===")
plot_storage_usage_donut_chart(storage_usage_df)

# %% ###### 3. STORAGE SLOT LIFESPAN ANALYSIS ######
print("\n" + "="*50)
print("3. STORAGE SLOT LIFESPAN ANALYSIS")
print("="*50)

# Storage statistics
print("\n=== Storage Slot Statistics ===")
storage_stats_df = get_storage_stats()
print("Storage Slot Activity Span Statistics:")
print(storage_stats_df)

storage_zero_df = get_storage_zero_lifespan_stats()
total_storage_slots = storage_stats_df['total_storage_slots'].values[0]
zero_storage_slots = storage_zero_df['count'].values[0]
print(f"\nStorage slots with lifespan == 0: {zero_storage_slots:,}")
print(f"Percentage of storage slots with lifespan == 0: {zero_storage_slots/total_storage_slots*100:.2f}%")
print_storage_usage_summary(storage_usage_df)

# %% Storage Slot Distribution by Activity Span Analysis
print("\n=== Storage Slot Distribution by Activity Span Analysis ===")

# Query storage slot data grouped by lifespan categories
storage_slot_lifespan_query = """
SELECT 
    CASE 
        WHEN lifespan = 0 THEN 'Zero Activity Span'
        WHEN lifespan <= 2628700 THEN ' Up to 1 Year'
        WHEN lifespan <= 5257400 THEN '1 to 2 Years'
        WHEN lifespan <= 7886100 THEN '2 to 3 Years'
        WHEN lifespan <= 10514800 THEN '3 to 4 Years'
        WHEN lifespan <= 13143500 THEN '4 to 5 Years'
        WHEN lifespan <= 15772200 THEN '5 to 6 Years'
        WHEN lifespan <= 18400900 THEN '6 to 7 Years'
        WHEN lifespan <= 21029600 THEN '7 to 8 Years'
        ELSE 'Over 8 Years'
    END as lifespan_category,
    COUNT(*) as total_storage_slots
FROM default.storage_lifespan
GROUP BY lifespan_category
ORDER BY
    CASE
        WHEN lifespan_category = 'Zero Activity Span' THEN 0
        WHEN lifespan_category = ' Up to 1 Year' THEN 1
        WHEN lifespan_category = '1 to 2 Years' THEN 2
        WHEN lifespan_category = '2 to 3 Years' THEN 3
        WHEN lifespan_category = '3 to 4 Years' THEN 4
        WHEN lifespan_category = '4 to 5 Years' THEN 5
        WHEN lifespan_category = '5 to 6 Years' THEN 6
        WHEN lifespan_category = '6 to 7 Years' THEN 7
        WHEN lifespan_category = '7 to 8 Years' THEN 8
        WHEN lifespan_category = 'Over 8 Years' THEN 9
    END
"""

# storage_slot_distribution = run_query(storage_slot_lifespan_query)
print("Storage Slot Distribution by Activity Span:")
print(storage_slot_distribution)

# Calculate percentages
total_slots = storage_slot_distribution['total_storage_slots'].sum()
storage_slot_distribution['percentage'] = (storage_slot_distribution['total_storage_slots'] / total_slots) * 100

def plot_storage_slot_lifespan_distribution():
    """Plot storage slot distribution by lifespan category"""
    fig, ax = plt.subplots(figsize=(14, 10))
    
    categories = storage_slot_distribution['lifespan_category']
    slot_counts = storage_slot_distribution['total_storage_slots']
    percentages = storage_slot_distribution['percentage']
    
    # Create horizontal bar chart with different colors for each category
    colors = [STANDARD_COLORS[i % len(STANDARD_COLORS)] for i in range(len(categories))]
    bars = ax.barh(range(len(categories)), slot_counts, color=colors)
    
    # Customize the chart
    ax.set_xlabel('Number of Storage Slots', fontsize=12)
    ax.set_ylabel('Activity Span Category', fontsize=12)
    ax.set_title('Storage Slot Distribution by Activity Span Category', fontsize=14, fontweight='bold')
    ax.set_yticks(range(len(categories)))
    ax.set_yticklabels(categories, fontsize=10)
    
    # Add value labels on bars
    max_width = slot_counts.max()
    for i, (count, pct) in enumerate(zip(slot_counts, percentages)):
        # For very large bars, put label inside; for smaller bars, outside
        if count > max_width * 0.6:  # Large bars - label inside
            label_x = count * 0.98
            ha = 'right'
            color = 'white'
        else:  # Small bars - label outside
            label_x = count + max_width * 0.01
            ha = 'left'
            color = 'black'
        
        ax.text(label_x, i, f'{count:,} ({pct:.1f}%)', 
               ha=ha, va='center', fontsize=9, fontweight='bold', color=color)
    
    # Adjust x-axis limits to ensure all labels fit
    ax.set_xlim(0, max_width * 1.15)
    
    plt.tight_layout()
    plt.show()

# Execute the plot
plot_storage_slot_lifespan_distribution()


# %% ###### 4. TOKEN CONTRACT COMPARISON ######
print("\n" + "="*50)
print("4. TOKEN CONTRACT COMPARISON")
print("="*50)

# Get token contract data
print("\n=== Token Contract Data Analysis ===")
combined_tokens_df = get_token_contracts_data()

print(f"Combined dataset shape: {combined_tokens_df.shape}")
print(f"ERC20 contracts: {len(combined_tokens_df[combined_tokens_df['token_type'] == 'ERC20']):,}")
print(f"ERC721 contracts: {len(combined_tokens_df[combined_tokens_df['token_type'] == 'ERC721']):,}")
print(f"Total token contracts: {len(combined_tokens_df):,}")

# %% Filter and analyze storage data
combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
print(f"\nContracts with storage data: {len(combined_tokens_filtered):,}")
print(f"Contracts without storage data: {len(combined_tokens_df) - len(combined_tokens_filtered):,}")

# %% Create token storage boxplots
print("\n=== Creating Token Storage Boxplots ===")
plot_token_storage_boxplot(combined_tokens_df)
print_token_storage_statistics(combined_tokens_df)

# %% Create token slot lifespan boxplots
print("\n=== Creating Token Slot Activity Span Boxplots ===")

combined_tokens_q50_filtered = combined_tokens_df.dropna(subset=['q50_slot_lifespan'])
print(f"Contracts with q50_slot_lifespan data: {len(combined_tokens_q50_filtered):,}")
print(f"Contracts without q50_slot_lifespan data: {len(combined_tokens_df) - len(combined_tokens_q50_filtered):,}")

plot_token_slot_lifespan_boxplot(combined_tokens_df)

# %% ###### END: ANALYSIS COMPLETE ######
print("\n" + "="*50)
print("ANALYSIS COMPLETE")
print("="*50)
print("✓ All tables created and populated")
print("✓ Account lifespan analysis completed")
print("✓ Contract size analysis completed")
print("✓ Storage slot analysis completed")
print("✓ Token contract comparison completed")
print("✓ All visualizations generated")
print("\nAnalysis workflow finished successfully!") 