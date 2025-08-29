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
    code_hash String,
    deployer String,
    factory String,
    last_access_block UInt64,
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
        argMax(code_hash, block_number) as code_hash,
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
        ci.code_hash,
        ci.deployer,
        ci.factory
    FROM default.accounts_lifespan_v2 as al
    GLOBAL INNER JOIN contract_info as ci ON al.address = ci.address
)
SELECT 
    cwfa.address,
    cwfa.n_code_bytes,
    cwfa.code_hash,
    cwfa.deployer,
    cwfa.factory,
    cwfa.last_access_block,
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
FROM contracts_with_lifespan as cwfa
GLOBAL LEFT JOIN default.contracts_grouped as cg 
    ON cwfa.address = cg.address
""",
    'contracts_by_code_hash': """
INSERT INTO default.contracts_by_code_hash
SELECT
    code_hash,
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
GROUP BY code_hash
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

    print(f"Accounts Lifespan V2 table: {accounts_lifespan_v2_final_count:,} rows")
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
        -- Lifespan distribution metrics (all accounts)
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

# Set style for better visualizations
plt.style.use('default')
sns.set_palette("husl")
plt.rcParams['figure.figsize'] = (12, 8)

def plot_distribution_histogram(data_df, title, account_type, color='#627EEA'):
    """Create a histogram for lifespan distribution"""
    plt.figure(figsize=(14, 8))
    plt.bar(data_df['lifespan_bin'], data_df['count'], 
            width=900, alpha=0.8, edgecolor=color, color=color)
    
    plt.ylabel('Count (log scale)', fontsize=12)
    plt.xlabel('Lifespan (blocks)', fontsize=12)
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

def create_boxplot_from_quantiles(df, title="Accounts Lifespan by Ethereum Network Upgrades"):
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
        patch.set_facecolor('#627EEA')
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
    # Add theoretical maximum lifespan as points only (no lines, but with legend)
    x_positions = range(1, len(era_names) + 1)
    plt.scatter(x_positions, theoretical_max_lifespans, color='red', s=20, alpha=0.8, 
                zorder=5, label='Max Possible Lifespan')
    
    plt.ylabel('Lifespan (blocks)', fontsize=12)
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
                    label='Contracts', color='#ff6b35', alpha=0.8)
    bars2 = plt.bar(x_pos + width/2, eoa_accounts_per_block, width,
                    label='EOAs', color='#627EEA', alpha=0.8)
    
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
                       label=f'Zero Lifespan {account_type} per Block', color='#ff6b35', alpha=0.8)
    bars_non_zero = ax1.bar(x_pos, non_zero_per_block, width, 
                           bottom=zero_per_block, label=f'Non-Zero Lifespan {account_type} per Block', 
                           color='#627EEA', alpha=0.8)
    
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
    plt.title(f'Zero Lifespan {account_type} per Block by Timeline', 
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
                       label='Zero Lifespan Contracts', color='#ff6b35', alpha=0.8)
    bars_non_zero = ax.bar(x_pos, non_zero_counts, width, 
                           bottom=zero_counts, label='Non-Zero Lifespan Contracts', 
                           color='#627EEA', alpha=0.8)
    
    # Customize the chart
    ax.set_xlabel('Contract Size Category', fontsize=14)
    ax.set_ylabel('Contract Count', fontsize=14)
    ax.set_title('Zero vs Non-Zero Lifespan Contracts by Size Category', 
                 fontsize=16, fontweight='bold', pad=20)
    ax.set_xticks(x_pos)
    ax.set_xticklabels(categories, rotation=45, ha='right', fontsize=12)
    ax.tick_params(axis='y', labelsize=12)
    ax.grid(True, alpha=0.3, axis='y')
    
    # Add percentage labels inside zero lifespan bars (if bar is large enough)
    max_total = max(total_counts)
    
    for i, (zero_count, pct, total_count) in enumerate(zip(zero_counts, zero_percentages, total_counts)):
        # Only add percentage label if the zero bar is tall enough (at least 3% of max height)
        if zero_count > max_total * 0.03:
            ax.text(i, zero_count/2, f'{pct:.1f}%', 
                    ha='center', va='center', fontsize=11, color='white', fontweight='bold')
    
    # Add total count labels above bars
    for i, total_count in enumerate(total_counts):
        ax.text(i, total_count + max_total * 0.01, f'{total_count:,}', 
                ha='center', va='bottom', fontsize=11, fontweight='bold')
    
    # Add legend
    ax.legend(loc='upper right', fontsize=12)
    
    plt.tight_layout()
    plt.show()

def plot_storage_usage_pie_chart(storage_usage_df):
    """Create pie chart showing contracts with vs without storage slots"""
    plt.figure(figsize=(10, 8))
    
    # Data for pie chart
    labels = ['With storage slot', 'Without storage slot']
    sizes = [
        storage_usage_df['contracts_with_storage_slots'].values[0],
        storage_usage_df['contracts_without_storage_slots'].values[0]
    ]
    colors = ['#627EEA', '#ff6b35']
    
    # Create pie chart with custom autopct function to show both percentage and count
    def autopct_format(pct):
        absolute = int(pct/100.*sum(sizes))
        return f'{pct:.1f}%\n({absolute:,})'
    
    wedges, texts, autotexts = plt.pie(sizes, labels=labels, colors=colors, autopct=autopct_format,
                                       startangle=90)
    
    # Customize the text
    for autotext in autotexts:
        autotext.set_color('white')
        autotext.set_fontweight('bold')
        autotext.set_fontsize(12)
    
    for text in texts:
        text.set_fontsize(12)
        text.set_fontweight('bold')
    
    plt.title('Distribution of Contracts by Storage Usage', 
              fontsize=16, fontweight='bold', pad=20)
    
    # Add total count as subtitle
    total_contracts = storage_usage_df['count'].values[0]
    plt.figtext(0.5, 0.02, f'Total Contracts: {total_contracts:,}', 
                ha='center', fontsize=12, style='italic')
    
    plt.axis('equal')  # Equal aspect ratio ensures that pie is drawn as a circle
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
    colors = ['#627EEA', '#ff6b35']
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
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
    colors = ['#627EEA', '#ff6b35']
    for patch, color in zip(bp['boxes'], colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.7)
    
    for element in ['whiskers', 'fliers', 'medians', 'caps']:
        plt.setp(bp[element], color='#2E4BC6')
    
    plt.ylabel('Median Slot Lifespan (blocks, log scale)', fontsize=12)
    plt.xlabel('Token Type', fontsize=12)
    plt.title('Distribution of Median Storage Slot Lifespan: ERC20 vs ERC721 Contracts', fontsize=14, fontweight='bold')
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
print("Contract Lifespan Statistics:")
print(contracts_stats_df)

eoa_stats_df = get_eoa_stats()
print("\nEOA Account Lifespan Statistics:")
print(eoa_stats_df)

erc20_stats_df = get_erc20_stats()
print("\nERC20 Account Lifespan Statistics:")
print(erc20_stats_df)

erc721_stats_df = get_erc721_stats()
print("\nERC721 Account Lifespan Statistics:")
print(erc721_stats_df)

# %% Analyze zero lifespan accounts
print("\n=== Zero Lifespan Analysis ===")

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
plot_distribution_histogram(eoa_dist_df, "EOA Account Lifespan Distribution", "EOA Accounts", '#627EEA')

# Contract Distribution
contract_dist_df = get_distribution_data("contracts")
plot_distribution_histogram(contract_dist_df, "Contract Account Lifespan Distribution", "Contract Accounts", '#ff6b35')

# %% Temporal analysis by era
print("\n=== Temporal Analysis by Network Upgrade Eras ===")

temporal_contracts_df = get_temporal_analysis("contracts", "contracts")
print("Contract Lifespan Evolution by Era:")
print(temporal_contracts_df.head(20))

temporal_eoa_df = get_temporal_analysis("eoa", "eoa")
print("\nEOA Lifespan Evolution by Era:")
print(temporal_eoa_df.head(20))

temporal_erc20_df = get_temporal_analysis("erc20_contracts", "erc20")
print("\nERC20 Lifespan Evolution by Era:")
print(temporal_erc20_df.head(20))

temporal_erc721_df = get_temporal_analysis("erc721_contracts", "erc721")
print("\nERC721 Lifespan Evolution by Era:")
print(temporal_erc721_df.head(20))

# %% Create temporal boxplots
print("\n=== Creating Temporal Boxplots ===")

create_boxplot_from_quantiles(temporal_contracts_df, "Contract Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_eoa_df, "EOA Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc20_df, "ERC20 Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc721_df, "ERC721 Lifespan by Ethereum Network Upgrades")

# %% Accounts per block comparison
print("\n=== Creating Accounts per Block Comparison ===")

plot_accounts_per_block_comparison(temporal_contracts_df, temporal_eoa_df)
print_summary_statistics(temporal_contracts_df, temporal_eoa_df)

# %% Plot zero lifespan timelines
print("\n=== Creating Zero Lifespan Timeline Plots ===")

plot_zero_lifespan_timeline(temporal_contracts_df, "Contracts")
plot_zero_lifespan_timeline(temporal_eoa_df, "EOAs")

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

# Top 5 code hashes by count
print("\n=== Top 5 Code Hashes by Contract Count ===")
top_by_count = contracts_by_code_hash_df.nlargest(5, 'count')[['code_hash', 'count', 'q50_lifespan', 'sum_total_storage_slots', 'slots_per_contract', 'zero_lifespan_percentage']]
print(top_by_count)

# Top 5 code hashes by median lifespan (only considering hashes with >= 100 contracts)
print("\n=== Top 5 Code Hashes by Median Lifespan (min 100 contracts) ===")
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

print(f"\nTop 10 Storage-Heavy Patterns:")
storage_heavy = contracts_sorted_by_storage.head(10)[['code_hash', 'count', 'sum_total_storage_slots', 'slots_per_contract', 'pattern_type']]
storage_heavy['storage_pct'] = (storage_heavy['sum_total_storage_slots'] / contracts_sorted_by_storage['sum_total_storage_slots'].sum() * 100).round(2)
print(storage_heavy)

# 3. Contract Lifecycle Analysis by Median Lifespan
print("\n=== 3. CONTRACT LIFECYCLE BY MEDIAN LIFESPAN ===")

# Define lifecycle categories by median lifespan (1 year = 2628700 blocks)
blocks_per_year = 2628700

def categorize_lifespan(q50_lifespan):
    """Categorize contracts by median lifespan in yearly intervals"""
    if q50_lifespan == 0:
        return '00 - Zero Lifespan'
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

print("Contract Lifecycle by Median Lifespan:")
print(lifecycle_analysis)

print(f"\nLifespan Distribution Insights:")
for category in lifecycle_analysis.index:
    patterns = lifecycle_analysis.loc[category, 'unique_patterns']
    contracts = lifecycle_analysis.loc[category, 'contract_percentage']
    storage = lifecycle_analysis.loc[category, 'storage_percentage']
    avg_lifespan = lifecycle_analysis.loc[category, 'q50_lifespan']
    print(f"• {category}: {patterns:,} patterns, {contracts}% contracts, {storage}% storage (avg: {avg_lifespan:,.0f} blocks)")

# Show top patterns in each major category
print(f"\n=== Top Patterns by Lifecycle Category ===")

# Zero lifespan patterns
zero_lifespan_patterns = contracts_by_code_hash_df[contracts_by_code_hash_df['lifecycle_category'] == '00 - Zero Lifespan'].nlargest(3, 'count')
if len(zero_lifespan_patterns) > 0:
    print(f"\nTop 3 Zero Lifespan Patterns:")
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

# %% Account Distribution by Lifespan Category
print("\n=== Creating Account Distribution by Lifespan Category ===")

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
            WHEN lifespan = 0 THEN '00 - Zero Lifespan'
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
    
    colors = plt.cm.Set3(range(10))  # Use colormap for consistent colors across categories
    
    # Create horizontal bar chart
    bars = ax.barh(range(len(account_data)), account_data['count'], 
                  color=[colors[j % len(colors)] for j in range(len(account_data))])
    
    # Set labels
    ax.set_yticks(range(len(account_data)))
    ax.set_yticklabels([cat.split(' - ')[1] for cat in account_data['lifecycle_category']], 
                      fontsize=10)
    ax.set_xlabel('Number of Accounts', fontsize=12)
    
    # Add total count in title
    total_accounts = account_data['count'].sum()
    ax.set_title(f'{account_type} Distribution by Lifespan (Total: {total_accounts:,})', 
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
    zero_lifespan = account_data[account_data['lifecycle_category'] == '00 - Zero Lifespan']['count'].sum()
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

# %% Create Deep State Analysis Visualizations
print("\n=== Creating Deep State Analysis Charts ===")

def plot_contract_distribution():
    """Plot contract distribution: Template vs Unique"""
    fig, ax = plt.subplots(figsize=(10, 8))
    
    pattern_pie_data = pattern_analysis['contract_percentage']
    pattern_counts = pattern_analysis['count']
    colors = ['#ff9999', '#66b3ff']
    
    # Create custom labels with both percentage and count
    def autopct_func(pct):
        # Find the corresponding count for this percentage
        for i, percentage in enumerate(pattern_pie_data.values):
            if abs(pct - percentage) < 0.1:  # Match with small tolerance
                count = pattern_counts.iloc[i]
                return f'{pct:.1f}%\n({count:,})'
        return f'{pct:.1f}%'
    
    ax.pie(pattern_pie_data.values, labels=pattern_pie_data.index, 
           autopct=autopct_func, colors=colors, startangle=90)
    ax.set_title('Contract Distribution: Template vs Unique', fontsize=14, fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_storage_by_pattern_type():
    """Plot storage usage by pattern type"""
    fig, ax = plt.subplots(figsize=(10, 8))
    
    storage_by_type = pattern_analysis['sum_total_storage_slots']
    bars = ax.bar(storage_by_type.index, storage_by_type.values, 
                  color=['#ff9999', '#66b3ff'])
    ax.set_title('Storage Slot Count by Pattern Type', fontsize=14, fontweight='bold')
    ax.set_ylabel('Total Storage Slots')
    ax.set_xlabel('Pattern Type')
    
    # Add value labels on bars
    for bar in bars:
        height = bar.get_height()
        ax.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                f'{int(height):,}', ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

# Execute visualizations
plot_contract_distribution()
plot_storage_by_pattern_type()


def plot_deployer_concentration(concentration_df):
    """Plot deployer concentration analysis"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 8))
    
    # Contract concentration
    bars1 = ax1.bar(concentration_df.index, concentration_df['contract_percentage'], 
                    color='#627EEA', alpha=0.8)
    ax1.set_title('Contract Deployment Concentration', fontsize=14, fontweight='bold')
    ax1.set_ylabel('% of Total Contracts', fontsize=12)
    ax1.set_xlabel('Deployer Tier', fontsize=12)
    
    # Add value labels on bars
    for i, (tier, row) in enumerate(concentration_df.iterrows()):
        height = row['contract_percentage']
        ax1.text(i, height + height*0.01, f'{height:.1f}%', 
                ha='center', va='bottom', fontweight='bold')
    
    # Storage concentration  
    bars2 = ax2.bar(concentration_df.index, concentration_df['storage_percentage'],
                    color='#ff6b35', alpha=0.8)
    ax2.set_title('Storage Concentration by Deployer Tier', fontsize=14, fontweight='bold')
    ax2.set_ylabel('% of Total Storage', fontsize=12)
    ax2.set_xlabel('Deployer Tier', fontsize=12)
    
    # Add value labels on bars
    for i, (tier, row) in enumerate(concentration_df.iterrows()):
        height = row['storage_percentage']
        ax2.text(i, height + height*0.01, f'{height:.1f}%', 
                ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_deployer_behavior_distribution(behavior_df):
    """Plot deployer behavior patterns"""
    fig, ax = plt.subplots(figsize=(14, 10))
    
    # Create stacked bars showing deployer count vs total contracts
    x_pos = range(len(behavior_df))
    width = 0.35
    
    # Deployer counts
    bars1 = ax.bar([x - width/2 for x in x_pos], behavior_df['deployer_count'], 
                   width, label='Number of Deployers', color='#627EEA', alpha=0.8)
    
    # Contract counts (scaled to be visible)
    max_deployer_count = behavior_df['deployer_count'].max()
    max_contract_count = behavior_df['total_contracts'].max()
    scale_factor = max_deployer_count / max_contract_count
    
    bars2 = ax.bar([x + width/2 for x in x_pos], 
                   behavior_df['total_contracts'] * scale_factor, 
                   width, label='Total Contracts (scaled)', color='#ff6b35', alpha=0.8)
    
    ax.set_xlabel('Deployer Scale', fontsize=12)
    ax.set_ylabel('Count', fontsize=12)
    ax.set_title('Deployer Distribution by Scale', fontsize=14, fontweight='bold')
    ax.set_xticks(x_pos)
    ax.set_xticklabels([scale.split('.')[1].strip() for scale in behavior_df.index], 
                       rotation=45, ha='right')
    ax.legend()
    ax.grid(True, alpha=0.3)
    
    # Add value labels
    for i, (scale, row) in enumerate(behavior_df.iterrows()):
        # Deployer count
        height1 = row['deployer_count']
        ax.text(i - width/2, height1 + height1*0.01,
                f'{int(height1):,}', ha='center', va='bottom', fontsize=9, fontweight='bold')
        
        # Contract count (actual values)
        actual_contracts = row['total_contracts']
        height2 = actual_contracts * scale_factor
        ax.text(i + width/2, height2 + height2*0.01,
                f'{actual_contracts:,}', ha='center', va='bottom', fontsize=9, fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_single_vs_multi_comparison(deployer_df):
    """Plot single-contract vs multi-contract deployer comparison"""
    fig, ((ax1, ax2), (ax3, ax4)) = plt.subplots(2, 2, figsize=(16, 12))
    
    # 1. Deployer counts
    bars1 = ax1.bar(deployer_df.index, deployer_df['deployer_count'], 
                    color=['#627EEA', '#ff6b35'], alpha=0.8)
    ax1.set_title('Number of Deployers', fontweight='bold')
    ax1.set_ylabel('Count')
    for i, (dtype, row) in enumerate(deployer_df.iterrows()):
        v = row['deployer_count']
        ax1.text(i, v + v*0.01, f'{v:,}', ha='center', va='bottom', fontweight='bold')
    
    # 2. Total contracts
    bars2 = ax2.bar(deployer_df.index, deployer_df['total_contracts'],
                    color=['#627EEA', '#ff6b35'], alpha=0.8)
    ax2.set_title('Total Contracts Deployed', fontweight='bold')
    ax2.set_ylabel('Contracts')
    for i, (dtype, row) in enumerate(deployer_df.iterrows()):
        v = row['total_contracts']
        ax2.text(i, v + v*0.01, f'{v:,}', ha='center', va='bottom', fontweight='bold')
    
    # 3. Average lifespan
    bars3 = ax3.bar(deployer_df.index, deployer_df['avg_contract_lifespan'],
                    color=['#627EEA', '#ff6b35'], alpha=0.8)
    ax3.set_title('Average Contract Lifespan', fontweight='bold')
    ax3.set_ylabel('Blocks')
    for i, (dtype, row) in enumerate(deployer_df.iterrows()):
        v = row['avg_contract_lifespan']
        ax3.text(i, v + v*0.01, f'{v:,.0f}', ha='center', va='bottom', fontweight='bold')
    
    # 4. Success rate
    bars4 = ax4.bar(deployer_df.index, deployer_df['overall_success_rate'],
                    color=['#627EEA', '#ff6b35'], alpha=0.8)
    ax4.set_title('Contract Success Rate (Non-Zero Lifespan)', fontweight='bold')
    ax4.set_ylabel('Success Rate (%)')
    for i, (dtype, row) in enumerate(deployer_df.iterrows()):
        v = row['overall_success_rate']
        ax4.text(i, v + v*0.01, f'{v:.1f}%', ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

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
    'avg_contract_lifespan': [single_contract_deployers['q50_lifespan'].mean(), 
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
    """Plot deployer count comparison"""
    deployer_counts = [len(single_contract_deployers), len(multiple_contract_deployers)]
    deployer_labels = ['Single Contract', 'Multiple Contracts']
    colors = ['#627EEA', '#ff6b35']
    
    fig, ax = plt.subplots(figsize=(10, 8))
    bars = ax.bar(deployer_labels, deployer_counts, color=colors, alpha=0.8)
    ax.set_title('Deployer Count by Type', fontsize=14, fontweight='bold')
    ax.set_ylabel('Number of Deployers')
    
    # Set y-axis limits to accommodate labels
    max_value = max(deployer_counts)
    ax.set_ylim(0, max_value * 1.15)
    
    for i, v in enumerate(deployer_counts):
        percentage = v / sum(deployer_counts) * 100
        ax.text(i, v + v*0.02, f'{v:,}\n({percentage:.1f}%)', 
                ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_contract_count_comparison():
    """Plot total contracts by deployer type"""
    contract_counts = [single_contract_deployers['count'].sum(), multiple_contract_deployers['count'].sum()]
    deployer_labels = ['Single Contract', 'Multiple Contracts']
    colors = ['#627EEA', '#ff6b35']
    
    fig, ax = plt.subplots(figsize=(10, 8))
    bars = ax.bar(deployer_labels, contract_counts, color=colors, alpha=0.8)
    ax.set_title('Total Contracts by Deployer Type', fontsize=14, fontweight='bold')
    ax.set_ylabel('Number of Contracts')
    
    # Set y-axis limits to accommodate labels
    max_value = max(contract_counts)
    ax.set_ylim(0, max_value * 1.15)
    
    for i, v in enumerate(contract_counts):
        percentage = v / sum(contract_counts) * 100
        ax.text(i, v + v*0.02, f'{v:,}\n({percentage:.1f}%)', 
                ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_average_lifespan_comparison():
    """Plot average median contract lifespan by deployer type"""
    avg_lifespans = [single_contract_deployers['q50_lifespan'].mean(), 
                    multiple_contract_deployers['q50_lifespan'].mean()]
    deployer_labels = ['Single Contract', 'Multiple Contracts']
    colors = ['#627EEA', '#ff6b35']
    
    fig, ax = plt.subplots(figsize=(10, 8))
    bars = ax.bar(deployer_labels, avg_lifespans, color=colors, alpha=0.8)
    ax.set_title('Average Contract Lifespan by Deployer Type', fontsize=14, fontweight='bold')
    ax.set_ylabel('Average Lifespan (blocks)')
    
    for i, v in enumerate(avg_lifespans):
        ax.text(i, v + v*0.01, f'{v:,.0f}', ha='center', va='bottom', fontweight='bold')
    
    plt.tight_layout()
    plt.show()

def plot_multiple_deployer_distribution():
    """Plot distribution of multiple contract deployers by contract count"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 8))
    
    # 1. Bar chart of distribution
    distribution_counts = distribution_summary.values
    distribution_labels = distribution_summary.index
    
    bars1 = ax1.bar(range(len(distribution_labels)), distribution_counts, 
                   color='#ff6b35', alpha=0.8)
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
            marker='o', linewidth=3, markersize=8, color='#627EEA')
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
    colors = ['#627EEA', '#ff6b35']
    
    bars1 = ax1.bar(deployer_labels, success_rates, color=colors, alpha=0.8)
    ax1.set_title('Contract Success Rate by Deployer Type', fontsize=14, fontweight='bold')
    ax1.set_ylabel('Success Rate (%)')
    ax1.set_ylim(0, 100)
    
    for i, v in enumerate(success_rates):
        ax1.text(i, v + 1, f'{v:.1f}%', ha='center', va='bottom', fontweight='bold')
    
    # 2. Lifespan distribution comparison (log scale)
    single_nonzero = single_contract_deployers[single_contract_deployers['q50_lifespan'] > 0]['q50_lifespan']
    multiple_nonzero = multiple_contract_deployers[multiple_contract_deployers['q50_lifespan'] > 0]['q50_lifespan']
    
    ax2.hist([single_nonzero, multiple_nonzero], bins=50, alpha=0.7, 
            label=['Single Contract', 'Multiple Contracts'], color=colors, density=True)
    ax2.set_title('Contract Lifespan Distribution (Non-Zero Only)', fontsize=14, fontweight='bold')
    ax2.set_xlabel('Contract Lifespan (blocks)')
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
top_ns = [1, 5, 10, 20, 100]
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
                  color='#ff6b35', alpha=0.8)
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

# %% Execute Deployer Analysis Visualizations
print("\n=== Creating Deployer Analysis Visualizations ===")
plot_deployer_count_comparison()
plot_contract_count_comparison()
plot_average_lifespan_comparison()
plot_contract_concentration()

# %% FACTORY ANALYSIS
print("\n" + "="*60)
print("FACTORY ANALYSIS")
print("="*60)

# Load contracts by factory data
print("\n=== Loading Factory Data ===")
contracts_by_factory_df = run_query("SELECT * FROM default.contracts_by_factory")
print(f"Loaded {len(contracts_by_factory_df):,} unique factories")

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

# Create comparison summary
factory_comparison = pd.DataFrame({
    'factory_count': [len(individual_factories), len(multi_contract_factories)],
    'total_contracts': [individual_factories['count'].sum(), multi_contract_factories['count'].sum()],
    'total_storage_slots': [individual_factories['sum_total_storage_slots'].sum(), 
                           multi_contract_factories['sum_total_storage_slots'].sum()],
    'avg_contract_lifespan': [individual_factories['q50_lifespan'].mean(), 
                             multi_contract_factories['q50_lifespan'].mean()],
    'avg_storage_per_contract': [individual_factories['slots_per_contract'].mean(),
                               multi_contract_factories['slots_per_contract'].mean()],
    'success_rate': [(individual_factories['q50_lifespan'] > 0).mean() * 100,
                    (multi_contract_factories['q50_lifespan'] > 0).mean() * 100]
}, index=['Individual Factory', 'Multi-Contract Factory'])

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

# Multi-contract factory distribution
print(f"\n=== Multi-Contract Factory Distribution ===")
factory_count_bins = [1, 2, 5, 10, 50, 100, 500, float('inf')]
factory_count_labels = ['2 contracts', '3-5 contracts', '6-10 contracts', 
                       '11-50 contracts', '51-100 contracts', '101-500 contracts', '500+ contracts']

multi_contract_factories['contract_count_category'] = pd.cut(
    multi_contract_factories['count'], 
    bins=factory_count_bins, 
    labels=factory_count_labels, 
    right=True, 
    include_lowest=False
)

factory_distribution_summary = multi_contract_factories['contract_count_category'].value_counts().sort_index()
print(factory_distribution_summary)

# %% ###### 2. CONTRACT SIZE ANALYSIS ######
print("\n" + "="*50)
print("2. CONTRACT SIZE ANALYSIS")
print("="*50)

# Contract size analysis
print("\n=== Contract Size Analysis ===")
contract_size_df = get_contract_size_analysis()
print("Contract Size Category Analysis Results:")
print(contract_size_df)

# %% Plot contract size analysis
print("\n=== Creating Contract Size Analysis Plot ===")
plot_contract_size_stacked_bar(contract_size_df)

# %% ###### 3. STORAGE SLOT LIFESPAN ANALYSIS ######
print("\n" + "="*50)
print("3. STORAGE SLOT LIFESPAN ANALYSIS")
print("="*50)

# Storage statistics
print("\n=== Storage Slot Statistics ===")
storage_stats_df = get_storage_stats()
print("Storage Slot Lifespan Statistics:")
print(storage_stats_df)

storage_zero_df = get_storage_zero_lifespan_stats()
total_storage_slots = storage_stats_df['total_storage_slots'].values[0]
zero_storage_slots = storage_zero_df['count'].values[0]
print(f"\nStorage slots with lifespan == 0: {zero_storage_slots:,}")
print(f"Percentage of storage slots with lifespan == 0: {zero_storage_slots/total_storage_slots*100:.2f}%")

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

# %% Plot storage usage pie chart
print("\n=== Creating Storage Usage Pie Chart ===")
plot_storage_usage_pie_chart(storage_usage_df)
print_storage_usage_summary(storage_usage_df)

# %% Storage Slot Distribution by Lifespan Analysis
print("\n=== Storage Slot Distribution by Lifespan Analysis ===")

# Query storage slot data grouped by lifespan categories
storage_slot_lifespan_query = """
SELECT 
    CASE 
        WHEN lifespan = 0 THEN 'Zero Lifespan'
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
        WHEN lifespan_category = 'Zero Lifespan' THEN 0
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

storage_slot_distribution = run_query(storage_slot_lifespan_query)
print("Storage Slot Distribution by Lifespan:")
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
    
    # Create horizontal bar chart
    bars = ax.barh(range(len(categories)), slot_counts, color='#627EEA', alpha=0.8)
    ax.set_title('Storage Slot Distribution by Lifespan Category', fontsize=16, fontweight='bold', pad=20)
    ax.set_xlabel('Number of Storage Slots', fontsize=12)
    ax.set_ylabel('Lifespan Category', fontsize=12)
    ax.set_yticks(range(len(categories)))
    ax.set_yticklabels(categories)
    
    # Add value labels on bars
    max_width = slot_counts.max()
    for i, (count, pct) in enumerate(zip(slot_counts, percentages)):
        # Smart label positioning
        if count > max_width * 0.6:  # Large bars - label inside
            label_x = count * 0.98
            ha = 'right'
            color = 'white'
        else:  # Small bars - label outside
            label_x = count + max_width * 0.01
            ha = 'left'
            color = 'black'
        
        ax.text(label_x, i, f'{count:,} ({pct:.1f}%)', 
               ha=ha, va='center', fontsize=10, fontweight='bold', color=color)
    
    # Extend x-axis to accommodate outside labels
    ax.set_xlim(0, max_width * 1.2)
    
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
print("\n=== Creating Token Slot Lifespan Boxplots ===")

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