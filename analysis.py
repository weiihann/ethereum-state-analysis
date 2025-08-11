# %%
from dotenv import load_dotenv
load_dotenv()  # This loads variables from .env into the environment

import os
username = "default"
password = ""
url = "192.168.1.252"
protocol = "http"

db_url = f"clickhouse+http://{username}:{password}@{url}/default?protocol={protocol}"

from sqlalchemy import create_engine

engine = create_engine(db_url)

# %%
import pandas as pd
from sqlalchemy import text


def run_query(query):
    with engine.connect() as conn:
        result = conn.execute(text(query))
        return pd.DataFrame(result.fetchall(), columns=result.keys())

# %%
# Test if the query works
test_query = """
SELECT max(block_number) FROM canonical_execution_nonce_reads;
"""

df = run_query(test_query)
df.head()

# %%
# --- Create predefined tables to help with queries
# Control variables
force_recreate = False  # Set to True to force recreation even if tables exist with data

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

# Check table status
print("=== Checking Table Status ===")
contracts_needs_processing = should_process_table("contracts", force_recreate)
eoa_needs_processing = should_process_table("eoa", force_recreate)

### DROP TABLES ###
drop_contracts_local = """
DROP TABLE IF EXISTS default.contracts_local on cluster '{cluster}' SYNC;
"""
drop_contracts = """
DROP TABLE IF EXISTS default.contracts on cluster '{cluster}' SYNC;
"""
drop_eoa_local = """
DROP TABLE IF EXISTS default.eoa_local on cluster '{cluster}' SYNC;
"""
drop_eoa = """
DROP TABLE IF EXISTS default.eoa on cluster '{cluster}' SYNC;
"""

### CREATE TABLES ###
create_contracts_local = """
CREATE TABLE default.contracts_local on cluster '{cluster}' (
    address String,
    n_code_bytes UInt32,
    lifespan UInt64,
    first_access_block UInt64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
"""
create_contracts = """
CREATE TABLE default.contracts on cluster '{cluster}' AS default.contracts_local
ENGINE = Distributed('{cluster}', default, contracts_local, cityHash64(address));
"""
create_eoa_local = """
CREATE TABLE default.eoa_local on cluster '{cluster}' (
    address String,
    lifespan UInt64,
    first_access_block UInt64
) ENGINE = ReplicatedMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}'
) PARTITION BY intDiv(first_access_block, 1000000)
ORDER BY (address);
"""
create_eoa = """
CREATE TABLE default.eoa on cluster '{cluster}' AS default.eoa_local
ENGINE = Distributed('{cluster}', default, eoa_local, cityHash64(address));
"""

### INSERT TABLES ###
insert_contracts = """
INSERT INTO default.contracts
SELECT c.address, c.n_code_bytes, c.lifespan, aa.first_access_block FROM (
    SELECT
        al.address,
        al.lifespan,
        c.n_code_bytes
    FROM default.accounts_lifespan as al FINAL
    GLOBAL INNER JOIN (
        SELECT 
            DISTINCT contract_address as address,
            min(n_code_bytes) as n_code_bytes
        FROM default.canonical_execution_contracts FINAL
        GROUP BY contract_address
        HAVING n_code_bytes > 0
    ) as c ON al.address = c.address
) AS c
GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
    ON c.address = aa.address
"""
insert_eoa = """
INSERT INTO default.eoa
SELECT e.address, e.lifespan, aa.first_access_block FROM (
    SELECT 
        al.address,
        al.lifespan
    FROM default.accounts_lifespan as al FINAL
    GLOBAL ANTI JOIN (
        SELECT DISTINCT contract_address 
        FROM default.canonical_execution_contracts FINAL
    ) c ON al.address = c.contract_address
) AS e
GLOBAL INNER JOIN default.accounts_first_access as aa FINAL
    ON e.address = aa.address
"""

# Process contracts table if needed
if contracts_needs_processing:
    print("\n=== Processing Contracts Table ===")
    
    # Drop existing tables
    print("Dropping existing contracts tables...")
    drop_queries = [drop_contracts_local, drop_contracts]
    for query in drop_queries:
        try:
            run_query(query)
            print("✓ Drop query executed successfully")
        except Exception as e:
            print(f"✗ Drop query failed: {e}")
    
    # Create new tables
    print("Creating contracts tables...")
    create_queries = [create_contracts_local, create_contracts]
    for query in create_queries:
        try:
            run_query(query)
            print("✓ Create query executed successfully")
        except Exception as e:
            print(f"✗ Create query failed: {e}")
    
    # Insert data
    print("Inserting contracts data...")
    try:
        run_query(insert_contracts)
        new_count = check_table_exists_and_count("contracts")
        print(f"✓ Insert completed - {new_count:,} contracts inserted")
    except Exception as e:
        print(f"✗ Insert query failed: {e}")
else:
    print("Contracts table processing skipped")

# Process EOA table if needed
if eoa_needs_processing:
    print("\n=== Processing EOA Table ===")
    
    # Drop existing tables
    print("Dropping existing EOA tables...")
    drop_queries = [drop_eoa_local, drop_eoa]
    for query in drop_queries:
        try:
            run_query(query)
            print("✓ Drop query executed successfully")
        except Exception as e:
            print(f"✗ Drop query failed: {e}")
    
    # Create new tables
    print("Creating EOA tables...")
    create_queries = [create_eoa_local, create_eoa]
    for query in create_queries:
        try:
            run_query(query)
            print("✓ Create query executed successfully")
        except Exception as e:
            print(f"✗ Create query failed: {e}")
    
    # Insert data
    print("Inserting EOA data...")
    try:
        run_query(insert_eoa)
        new_count = check_table_exists_and_count("eoa")
        print(f"✓ Insert completed - {new_count:,} EOAs inserted")
    except Exception as e:
        print(f"✗ Insert query failed: {e}")
else:
    print("EOA table processing skipped")

print("\n=== Final Table Status ===")
contracts_final_count = check_table_exists_and_count("contracts")
eoa_final_count = check_table_exists_and_count("eoa")
print(f"Contracts table: {contracts_final_count:,} rows")
print(f"EOA table: {eoa_final_count:,} rows")

# %% [markdown]
# ## 1. Account Lifespans
# 
# First, let's examine the basic statistics and distribution of account lifespans to understand the overall patterns in Ethereum state.

# %%
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats
from IPython import get_ipython
import warnings

warnings.filterwarnings('ignore')
ipython = get_ipython()

# Set style for better visualizations
plt.style.use('default')
sns.set_palette("husl")
plt.rcParams['figure.figsize'] = (12, 8)

# %%
query_contract_only_stats = """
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

contracts_stats_df = run_query(query_contract_only_stats)
print("Contract Lifespan Statistics:")
contracts_stats_df

# %%
# Check how many contracts with lifespan == 0
query_contracts_with_lifespan_0 = """
SELECT COUNT(*) as count
FROM default.contracts
WHERE lifespan = 0
"""

contracts_with_lifespan_0_df = run_query(query_contracts_with_lifespan_0)
print(f"Number of contracts with lifespan == 0: {contracts_with_lifespan_0_df['count'].values[0]}")
print(f"Percentage of contracts with lifespan == 0: {contracts_with_lifespan_0_df['count'].values[0] / contracts_stats_df['total_contracts'].values[0] * 100}%")

# %%
query_eoa_only_stats = """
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

eoa_stats_df = run_query(query_eoa_only_stats)
print("EOA Account Lifespan Statistics:")
eoa_stats_df

# %%
# Check how many EOAs with lifespan == 0
query_eoa_with_lifespan_0 = """
SELECT COUNT(*) as count
FROM default.eoa
WHERE lifespan = 0
"""

eoa_with_lifespan_0_df = run_query(query_eoa_with_lifespan_0)
print(f"Number of EOAs with lifespan == 0: {eoa_with_lifespan_0_df['count'].values[0]}")
print(f"Percentage of EOAs with lifespan == 0: {eoa_with_lifespan_0_df['count'].values[0] / eoa_stats_df['total_accounts'].values[0] * 100}%")

# %%
# Query for EOA distribution (using the optimized ANTI JOIN approach)
query_eoa_distribution = """
SELECT 
    FLOOR(lifespan / 1000) * 1000 as lifespan_bin,
    COUNT(*) as count
FROM default.eoa
GROUP BY lifespan_bin
ORDER BY lifespan_bin
"""

# Query for Contract distribution
query_contract_distribution = """
SELECT 
    FLOOR(lifespan / 1000) * 1000 as lifespan_bin,
    COUNT(*) as count
FROM default.contracts
GROUP BY lifespan_bin
ORDER BY lifespan_bin
"""

# Execute queries
print("Fetching EOA lifespan distribution data...")
eoa_dist_df = run_query(query_eoa_distribution)

print("Fetching Contract lifespan distribution data...")
contract_dist_df = run_query(query_contract_distribution)

print(f"EOA distribution data points: {len(eoa_dist_df)}")
print(f"Contract distribution data points: {len(contract_dist_df)}")

# %%
# EOA Distribution Plot
plt.figure(figsize=(14, 8))
plt.bar(eoa_dist_df['lifespan_bin'], eoa_dist_df['count'], 
        width=900, alpha=0.8, edgecolor='#627EEA', color='#627EEA')

plt.ylabel('Count (log scale)', fontsize=12)
plt.xlabel('Lifespan (blocks)', fontsize=12)
plt.title('EOA Account Lifespan Distribution', fontsize=14, fontweight='bold')
plt.yscale('log')
plt.grid(True, alpha=0.3)

# Add summary statistics as text
total_eoa = eoa_dist_df['count'].sum()
plt.text(0.02, 0.98, f'Total EOA Accounts: {total_eoa:,}', 
         transform=plt.gca().transAxes, fontsize=12, 
         verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))

plt.tight_layout()
plt.show()

# %%
# Contract Distribution Plot
plt.figure(figsize=(14, 8))
plt.bar(contract_dist_df['lifespan_bin'], contract_dist_df['count'], 
        width=900, alpha=0.8, edgecolor='#ff6b35', color='#ff6b35')

plt.ylabel('Count (log scale)', fontsize=12)
plt.xlabel('Lifespan (blocks)', fontsize=12)
plt.title('Contract Account Lifespan Distribution', fontsize=14, fontweight='bold')
plt.yscale('log')
plt.grid(True, alpha=0.3)

# Add summary statistics as text
total_contract = contract_dist_df['count'].sum()
plt.text(0.02, 0.98, f'Total Contract Accounts: {total_contract:,}', 
         transform=plt.gca().transAxes, fontsize=12, 
         verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.8))

plt.tight_layout()
plt.show()

# %% [markdown]
# ### Compare Contract Types

# %%
query_erc20_stats = """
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
FROM default.accounts_lifespan as al FINAL
GLOBAL INNER JOIN (
    SELECT DISTINCT erc20
    FROM default.canonical_execution_erc20_transfers
) c ON al.address = c.erc20
"""

erc20_stats_df = run_query(query_erc20_stats)
print("ERC20 Account Lifespan Statistics:")
erc20_stats_df

# %% [markdown]
# ## 2. Storage Slot Lifespan

# %%
# Q1.2: Storage Lifespan Basic Statistics
query_storage_stats = """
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
FROM default.storage_lifespan FINAL
"""

storage_stats_df = run_query(query_storage_stats)
print("Storage Slot Lifespan Statistics:")
storage_stats_df

# %%
# Get the number of storage slots with lifespan == 0
query_storage_slots_with_lifespan_0 = """
SELECT COUNT(*) as count
FROM default.storage_lifespan FINAL
WHERE lifespan = 0
"""

storage_slots_with_lifespan_0_df = run_query(query_storage_slots_with_lifespan_0)
print(f"Number of storage slots with lifespan == 0: {storage_slots_with_lifespan_0_df['count'].values[0]}")
print(f"Percentage of storage slots with lifespan == 0: {storage_slots_with_lifespan_0_df['count'].values[0] / storage_stats_df['total_storage_slots'].values[0] * 100:.2f}%")

# %%
# Execute the storage distribution query
print("=== Storage Lifespan Distribution ===")

query_storage_lifespan_distribution = """
SELECT
    FLOOR(lifespan / 1000) * 1000 as lifespan_bin,
    COUNT(*) as count
FROM default.storage_lifespan FINAL
GROUP BY lifespan_bin
ORDER BY lifespan_bin
"""

print("Fetching storage lifespan distribution...")
storage_lifespan_distribution_df = run_query(query_storage_lifespan_distribution)
storage_lifespan_distribution_df.head(10)

# %%
plt.figure(figsize=(14, 8))
plt.bar(storage_lifespan_distribution_df['lifespan_bin'], storage_lifespan_distribution_df['count'], 
        width=900, alpha=0.8, edgecolor='#627EEA')
plt.ylabel('Count (log scale)')
plt.xlabel('Lifespan (blocks)')
plt.title('Storage Slot Lifespan Distribution')
plt.yscale('log')
plt.show()

# %% [markdown]
# ## Q2.1: Temporal Evolution of State Lifespan Patterns
# 
# To understand how state patterns have evolved, we need to map lifespans to their creation periods and analyze trends over time.

# %%
def create_boxplot_from_quantiles(df, title="Accounts Lifespan by Ethereum Network Upgrades"):
    """Create boxplot using pre-calculated quantiles"""
    
    # Use plt.figure() instead of plt.subplots()
    plt.figure(figsize=(16, 10))
    
    # Prepare data for boxplot
    era_names = df['creation_era'].tolist()
    
    # Create box plot data structure
    # For matplotlib boxplot with custom quantiles, we need to simulate the data points
    boxplot_data = []
    theoretical_max_lifespans = []
    
    # Hardcoded current max block (you can update this)
    current_max_block = 22431083
    
    for idx, row in df.iterrows():
        # Create a simulated distribution based on quantiles
        # This gives us the box plot appearance without raw data
        min_val = row['min_lifespan']
        q25 = row['p25_lifespan'] 
        median = row['p50_lifespan']
        q75 = row['p75_lifespan']
        q90 = row['p90_lifespan']
        max_val = row['max_lifespan']
        
        # Calculate theoretical maximum lifespan
        theoretical_max = current_max_block - row['block_start']
        theoretical_max_lifespans.append(theoretical_max)
        
        # Create artificial data points that represent the distribution
        # This is a common technique when you only have summary statistics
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

# %%
# By hard fork analysis (contracts only)
query_temporal_contracts = """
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
            WHEN first_access_block < 11052284 THEN 'Muir Glacier (9.2M-11.05M)'
            WHEN first_access_block < 12965000 THEN 'Berlin (11.05M-12.96M)'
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
            WHEN first_access_block < 11052284 THEN 9200000
            WHEN first_access_block < 12965000 THEN 11052284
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
            WHEN first_access_block < 11052284 THEN 11052283
            WHEN first_access_block < 12965000 THEN 12964999
            WHEN first_access_block < 13773000 THEN 13772999
            WHEN first_access_block < 15050000 THEN 15049999
            WHEN first_access_block < 15537394 THEN 15537393
            WHEN first_access_block < 17034870 THEN 17034869
            WHEN first_access_block < 19426587 THEN 19426586
            WHEN first_access_block < 22431084 THEN 22431083
            ELSE -1
        END as block_end
    FROM default.contracts
)
SELECT 
    creation_era,
    block_start,
    block_end,
    (block_end - block_start + 1) as block_range,
    COUNT(*) as account_count,
    COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
    MIN(lifespan) as min_lifespan,
    MAX(lifespan) as max_lifespan,
    quantile(0.25)(lifespan) as p25_lifespan,
    quantile(0.5)(lifespan) as p50_lifespan,
    quantile(0.75)(lifespan) as p75_lifespan,
    quantile(0.90)(lifespan) as p90_lifespan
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
        WHEN creation_era = 'Muir Glacier (9.2M-11.05M)' THEN 10
        WHEN creation_era = 'Berlin (11.05M-12.96M)' THEN 11
        WHEN creation_era = 'London (12.96M-13.77M)' THEN 12
        WHEN creation_era = 'Arrow Glacier (13.77M-15.05M)' THEN 13
        WHEN creation_era = 'Gray Glacier (15.05M-15.53M)' THEN 14
        WHEN creation_era = 'Paris (The Merge) (15.53M-17.03M)' THEN 15
        WHEN creation_era = 'Shapella (17.03M-19.42M)' THEN 16
        WHEN creation_era = 'Dencun (19.42M-22.43M)' THEN 17
        ELSE 18
    END
"""

temporal_contracts_df = run_query(query_temporal_contracts)
print("Contract Lifespan Evolution by Era:")
temporal_contracts_df.head(20)

# %%
# By hard fork analysis (contracts only)
query_temporal_eoa = """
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
            WHEN first_access_block < 11052284 THEN 'Muir Glacier (9.2M-11.05M)'
            WHEN first_access_block < 12965000 THEN 'Berlin (11.05M-12.96M)'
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
            WHEN first_access_block < 11052284 THEN 9200000
            WHEN first_access_block < 12965000 THEN 11052284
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
            WHEN first_access_block < 11052284 THEN 11052283
            WHEN first_access_block < 12965000 THEN 12964999
            WHEN first_access_block < 13773000 THEN 13772999
            WHEN first_access_block < 15050000 THEN 15049999
            WHEN first_access_block < 15537394 THEN 15537393
            WHEN first_access_block < 17034870 THEN 17034869
            WHEN first_access_block < 19426587 THEN 19426586
            WHEN first_access_block < 22431084 THEN 22431083
            ELSE -1
        END as block_end
    FROM default.eoa
)
SELECT 
    creation_era,
    block_start,
    block_end,
    (block_end - block_start + 1) as block_range,
    COUNT(*) as account_count,
    COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
    MIN(lifespan) as min_lifespan,
    MAX(lifespan) as max_lifespan,
    quantile(0.25)(lifespan) as p25_lifespan,
    quantile(0.5)(lifespan) as p50_lifespan,
    quantile(0.75)(lifespan) as p75_lifespan,
    quantile(0.90)(lifespan) as p90_lifespan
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
        WHEN creation_era = 'Muir Glacier (9.2M-11.05M)' THEN 10
        WHEN creation_era = 'Berlin (11.05M-12.96M)' THEN 11
        WHEN creation_era = 'London (12.96M-13.77M)' THEN 12
        WHEN creation_era = 'Arrow Glacier (13.77M-15.05M)' THEN 13
        WHEN creation_era = 'Gray Glacier (15.05M-15.53M)' THEN 14
        WHEN creation_era = 'Paris (The Merge) (15.53M-17.03M)' THEN 15
        WHEN creation_era = 'Shapella (17.03M-19.42M)' THEN 16
        WHEN creation_era = 'Dencun (19.42M-22.43M)' THEN 17
        ELSE 18
    END
"""

temporal_eoa_df = run_query(query_temporal_eoa)
print("EOA Lifespan Evolution by Era:")
temporal_eoa_df.head(20)

# %%
create_boxplot_from_quantiles(temporal_contracts_df, "Contract Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_eoa_df, "EOA Lifespan by Ethereum Network Upgrades")

# %%
# Create a bar chart of accounts_per_block for contracts and EOAs per timeline

# First ensure we have the data by running the queries if not already done
if 'temporal_contracts_df' not in locals() or 'temporal_eoa_df' not in locals():
    print("Running temporal analysis queries...")
    temporal_contracts_df = run_query(query_temporal_contracts)
    temporal_eoa_df = run_query(query_temporal_eoa)

# Create the bar chart comparison
plt.figure(figsize=(16, 10))

# Set up the bar positions
eras = temporal_contracts_df['creation_era'].tolist()
x_pos = np.arange(len(eras))
width = 0.35

# Extract accounts_per_block data
contracts_accounts_per_block = temporal_contracts_df['accounts_per_block'].tolist()
eoa_accounts_per_block = temporal_eoa_df['accounts_per_block'].tolist()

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

# # # Use log scale for better visibility of differences
# plt.yscale('log')

plt.tight_layout()
plt.show()

# Print summary statistics
print("\n=== Summary Statistics ===")
print(f"Total Contract Accounts: {temporal_contracts_df['account_count'].sum():,}")
print(f"Total EOA Accounts: {temporal_eoa_df['account_count'].sum():,}")
print(f"Average Contracts per Block (overall): {temporal_contracts_df['accounts_per_block'].mean():.6f}")
print(f"Average EOAs per Block (overall): {temporal_eoa_df['accounts_per_block'].mean():.6f}")

# Show top 5 eras by activity
print(f"\nTop 5 Eras by Contract Creation Rate:")
top_contract_eras = temporal_contracts_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
for _, row in top_contract_eras.iterrows():
    print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} contracts/block")

print(f"\nTop 5 Eras by EOA Creation Rate:")
top_eoa_eras = temporal_eoa_df.nlargest(5, 'accounts_per_block')[['creation_era', 'accounts_per_block']]
for _, row in top_eoa_eras.iterrows():
    print(f"  {row['creation_era']}: {row['accounts_per_block']:.6f} EOAs/block")

# %%
# Analyze zero lifespan of EOA and contracts by timeline
# Query to analyze zero lifespan contracts by timeline/era
query_zero_lifespan_contracts_by_timeline = """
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
            WHEN first_access_block < 11052284 THEN 'Muir Glacier (9.2M-11.05M)'
            WHEN first_access_block < 12965000 THEN 'Berlin (11.05M-12.96M)'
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
            WHEN first_access_block < 11052284 THEN 9200000
            WHEN first_access_block < 12965000 THEN 11052284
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
            WHEN first_access_block < 11052284 THEN 11052283
            WHEN first_access_block < 12965000 THEN 12964999
            WHEN first_access_block < 13773000 THEN 13772999
            WHEN first_access_block < 15050000 THEN 15049999
            WHEN first_access_block < 15537394 THEN 15537393
            WHEN first_access_block < 17034870 THEN 17034869
            WHEN first_access_block < 19426587 THEN 19426586
            WHEN first_access_block < 22431084 THEN 22431083
            ELSE -1
        END as block_end
    FROM default.contracts
)
SELECT 
    creation_era,
    block_start,
    block_end,
    (block_end - block_start + 1) as block_range,
    COUNT(*) as total_contracts,
    COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_contracts,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage,
    COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as non_zero_lifespan_contracts,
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
        WHEN creation_era = 'Muir Glacier (9.2M-11.05M)' THEN 10
        WHEN creation_era = 'Berlin (11.05M-12.96M)' THEN 11
        WHEN creation_era = 'London (12.96M-13.77M)' THEN 12
        WHEN creation_era = 'Arrow Glacier (13.77M-15.05M)' THEN 13
        WHEN creation_era = 'Gray Glacier (15.05M-15.53M)' THEN 14
        WHEN creation_era = 'Paris (The Merge) (15.53M-17.03M)' THEN 15
        WHEN creation_era = 'Shapella (17.03M-19.42M)' THEN 16
        WHEN creation_era = 'Dencun (19.42M-22.43M)' THEN 17
        ELSE 18
    END
"""

# Query to analyze zero lifespan EOAs by timeline/era
query_zero_lifespan_eoa_by_timeline = """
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
            WHEN first_access_block < 11052284 THEN 'Muir Glacier (9.2M-11.05M)'
            WHEN first_access_block < 12965000 THEN 'Berlin (11.05M-12.96M)'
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
            WHEN first_access_block < 11052284 THEN 9200000
            WHEN first_access_block < 12965000 THEN 11052284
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
            WHEN first_access_block < 11052284 THEN 11052283
            WHEN first_access_block < 12965000 THEN 12964999
            WHEN first_access_block < 13773000 THEN 13772999
            WHEN first_access_block < 15050000 THEN 15049999
            WHEN first_access_block < 15537394 THEN 15537393
            WHEN first_access_block < 17034870 THEN 17034869
            WHEN first_access_block < 19426587 THEN 19426586
            WHEN first_access_block < 22431084 THEN 22431083
            ELSE -1
        END as block_end
    FROM default.eoa
)
SELECT 
    creation_era,
    block_start,
    block_end,
    (block_end - block_start + 1) as block_range,
    COUNT(*) as total_eoas,
    COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_eoas,
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage,
    COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as non_zero_lifespan_eoas,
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
        WHEN creation_era = 'Muir Glacier (9.2M-11.05M)' THEN 10
        WHEN creation_era = 'Berlin (11.05M-12.96M)' THEN 11
        WHEN creation_era = 'London (12.96M-13.77M)' THEN 12
        WHEN creation_era = 'Arrow Glacier (13.77M-15.05M)' THEN 13
        WHEN creation_era = 'Gray Glacier (15.05M-15.53M)' THEN 14
        WHEN creation_era = 'Paris (The Merge) (15.53M-17.03M)' THEN 15
        WHEN creation_era = 'Shapella (17.03M-19.42M)' THEN 16
        WHEN creation_era = 'Dencun (19.42M-22.43M)' THEN 17
        ELSE 18
    END
"""

print("=== Zero Lifespan Analysis by Timeline ===")
print("Executing queries to analyze zero lifespan patterns across Ethereum network upgrade eras...")

# Execute the queries
print("\nFetching zero lifespan contracts data by timeline...")
zero_lifespan_contracts_timeline_df = run_query(query_zero_lifespan_contracts_by_timeline)

print("Fetching zero lifespan EOAs data by timeline...")
zero_lifespan_eoa_timeline_df = run_query(query_zero_lifespan_eoa_by_timeline)

# %%
# Display the results
print("\n=== Contracts Zero Lifespan Analysis by Era ===")
zero_lifespan_contracts_timeline_df

# %%
print("\n=== EOAs Zero Lifespan Analysis by Era ===")  
zero_lifespan_eoa_timeline_df

# %%
# Absolute Stacked Bar Chart with Accounts per Block for Contracts
fig, ax1 = plt.subplots(figsize=(16, 10))

# Prepare data
eras = zero_lifespan_contracts_timeline_df['creation_era'].tolist()
zero_counts = zero_lifespan_contracts_timeline_df['zero_lifespan_contracts'].tolist()
non_zero_counts = zero_lifespan_contracts_timeline_df['non_zero_lifespan_contracts'].tolist()
zero_percentages = zero_lifespan_contracts_timeline_df['zero_lifespan_percentage'].tolist()
accounts_per_block = zero_lifespan_contracts_timeline_df['accounts_per_block'].tolist()

# Calculate zero and non-zero accounts per block
zero_per_block = [(zero / (row['block_end'] - row['block_start'] + 1)) 
                  for zero, _, row in zip(zero_counts, non_zero_counts, 
                                         zero_lifespan_contracts_timeline_df.itertuples())]
non_zero_per_block = [(non_zero / (row['block_end'] - row['block_start'] + 1)) 
                      for _, non_zero, row in zip(zero_counts, non_zero_counts, 
                                                 zero_lifespan_contracts_timeline_df.itertuples())]

# Set up positions and width for bars
x_pos = np.arange(len(eras))
width = 0.6

# Create the stacked bars (accounts per block)
bars_zero = ax1.bar(x_pos, zero_per_block, width, 
                   label='Zero Lifespan Contracts per Block', color='#ff6b35', alpha=0.8)
bars_non_zero = ax1.bar(x_pos, non_zero_per_block, width, 
                       bottom=zero_per_block, label='Non-Zero Lifespan Contracts per Block', 
                       color='#627EEA', alpha=0.8)

# Customize the primary y-axis (accounts per block)
ax1.set_xlabel('Ethereum Network Upgrade Eras', fontsize=12)
ax1.set_ylabel('Contracts per Block', fontsize=12, color='black')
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
plt.title('Contract Lifespan Analysis: Contracts per Block with Zero Lifespan Percentage by Era', 
          fontsize=14, fontweight='bold', pad=20)
ax1.legend(loc='upper left')

plt.tight_layout()
plt.show()

# Create similar chart for EOAs
fig, ax1 = plt.subplots(figsize=(16, 10))

# Prepare EOA data
eras_eoa = zero_lifespan_eoa_timeline_df['creation_era'].tolist()
zero_counts_eoa = zero_lifespan_eoa_timeline_df['zero_lifespan_eoas'].tolist()
non_zero_counts_eoa = zero_lifespan_eoa_timeline_df['non_zero_lifespan_eoas'].tolist()
zero_percentages_eoa = zero_lifespan_eoa_timeline_df['zero_lifespan_percentage'].tolist()
accounts_per_block_eoa = zero_lifespan_eoa_timeline_df['accounts_per_block'].tolist()

# Calculate zero and non-zero EOAs per block
zero_per_block_eoa = [(zero / (row['block_end'] - row['block_start'] + 1)) 
                      for zero, _, row in zip(zero_counts_eoa, non_zero_counts_eoa, 
                                             zero_lifespan_eoa_timeline_df.itertuples())]
non_zero_per_block_eoa = [(non_zero / (row['block_end'] - row['block_start'] + 1)) 
                          for _, non_zero, row in zip(zero_counts_eoa, non_zero_counts_eoa, 
                                                     zero_lifespan_eoa_timeline_df.itertuples())]

# Create the stacked bars (accounts per block) for EOAs
bars_zero_eoa = ax1.bar(x_pos, zero_per_block_eoa, width, 
                       label='Zero Lifespan EOAs per Block', color='#ff6b35', alpha=0.8)
bars_non_zero_eoa = ax1.bar(x_pos, non_zero_per_block_eoa, width, 
                           bottom=zero_per_block_eoa, label='Non-Zero Lifespan EOAs per Block', 
                           color='#627EEA', alpha=0.8)

# Customize the primary y-axis (accounts per block)
ax1.set_xlabel('Ethereum Network Upgrade Eras', fontsize=12)
ax1.set_ylabel('EOAs per Block', fontsize=12, color='black')
ax1.set_xticks(x_pos)
ax1.set_xticklabels(eras_eoa, rotation=45, ha='right')
ax1.tick_params(axis='y', labelcolor='black')
ax1.grid(True, alpha=0.3, axis='y')

# Add percentage labels inside zero lifespan bars (if bar is large enough)
max_total_per_block_eoa = max(accounts_per_block_eoa)

for i, (zero_pb, pct) in enumerate(zip(zero_per_block_eoa, zero_percentages_eoa)):
    # Only add percentage label if the zero bar is tall enough (at least 3% of max height)
    if zero_pb > max_total_per_block_eoa * 0.03:
        ax1.text(i, zero_pb/2, f'{pct:.1f}%', 
                ha='center', va='center', fontsize=9, color='white', fontweight='bold')

# Add total EOAs per block labels above bars
for i, total_pb in enumerate(accounts_per_block_eoa):
    ax1.text(i, total_pb + max_total_per_block_eoa * 0.01, f'{total_pb:.3f}', 
             ha='center', va='bottom', fontsize=10, fontweight='bold')

# Title and legend
plt.title('EOA Lifespan Analysis: EOAs per Block with Zero Lifespan Percentage by Era', 
          fontsize=14, fontweight='bold', pad=20)
ax1.legend(loc='upper left')

plt.tight_layout()
plt.show()

# Print detailed summary with per-block metrics
print("\n=== Detailed Era Analysis (Normalized by Block Range) ===")
print("\nContracts:")
print(f"{'Era':<30} {'Blocks':<10} {'Total/Block':<12} {'Zero/Block':<12} {'Zero %':<8} {'Non-Zero/Block':<15}")
print("-" * 95)
for _, row in zero_lifespan_contracts_timeline_df.iterrows():
    block_range = row['block_end'] - row['block_start'] + 1
    zero_per_block_calc = row['zero_lifespan_contracts'] / block_range
    non_zero_per_block_calc = row['non_zero_lifespan_contracts'] / block_range
    print(f"{row['creation_era']:<30} {block_range:<10,} "
          f"{row['accounts_per_block']:<12.3f} {zero_per_block_calc:<12.3f} "
          f"{row['zero_lifespan_percentage']:<8.1f} {non_zero_per_block_calc:<15.3f}")

print("\nEOAs:")
print(f"{'Era':<30} {'Blocks':<10} {'Total/Block':<12} {'Zero/Block':<12} {'Zero %':<8} {'Non-Zero/Block':<15}")
print("-" * 95)
for _, row in zero_lifespan_eoa_timeline_df.iterrows():
    block_range = row['block_end'] - row['block_start'] + 1
    zero_per_block_calc = row['zero_lifespan_eoas'] / block_range
    non_zero_per_block_calc = row['non_zero_lifespan_eoas'] / block_range
    print(f"{row['creation_era']:<30} {block_range:<10,} "
          f"{row['accounts_per_block']:<12.3f} {zero_per_block_calc:<12.3f} "
          f"{row['zero_lifespan_percentage']:<8.1f} {non_zero_per_block_calc:<15.3f}")

# %% [markdown]
# ### By Contract Size

# %%
# Analyze lifespan based on contract size category

# Define size bins and labels as specified
size_bins = [0, 1023, 5119, 10239, 20479, float('inf')]
size_labels = ['Tiny (<1KiB)', 'Small (1-5KiB)', 'Medium (5-10KiB)', 
               'Large (10-20KiB)', 'Very Large (20-24KiB)']

print("=== Contract Lifespan Analysis by Size Category ===")
print(f"Size bins: {size_bins}")
print(f"Size labels: {size_labels}")

# Query for contract size analysis with the specified bins
query_contract_size_category_analysis = """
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
    SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage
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

print("Executing contract size category analysis query...")
contract_size_category_df = run_query(query_contract_size_category_analysis)

print("Contract Size Category Analysis Results:")
contract_size_category_df



# %%
# 1. Contract Count by Size Category
plt.figure(figsize=(12, 8))
bars1 = plt.bar(contract_size_category_df['size_category'], contract_size_category_df['contract_count'], 
                color='#ff6b35', alpha=0.8, edgecolor='black', linewidth=1)
plt.ylabel('Contract Count', fontsize=14)
plt.xlabel('Contract Size Category', fontsize=14)
plt.title('Contract Count by Size Category', fontsize=16, fontweight='bold')
plt.xticks(rotation=45, ha='right', fontsize=12)
plt.yticks(fontsize=12)
# plt.yscale('log')

# Add value labels
for bar in bars1:
    height = bar.get_height()
    plt.text(bar.get_x() + bar.get_width()/2., height,
             f'{int(height):,}', ha='center', va='bottom', fontsize=11, fontweight='bold')
plt.show()

# 2. Box plot of lifespan distributions by size category (using quantiles)
plt.figure(figsize=(14, 8))
categories = contract_size_category_df['size_category'].tolist()
boxplot_data = []

for _, row in contract_size_category_df.iterrows():
    # Create artificial data points representing the distribution
    artificial_data = [
        row['min_lifespan'],
        row['q25_lifespan'], row['q25_lifespan'], row['q25_lifespan'],  
        row['median_lifespan'], row['median_lifespan'], row['median_lifespan'], row['median_lifespan'], row['median_lifespan'],
        row['q75_lifespan'], row['q75_lifespan'], row['q75_lifespan'],  
        row['q90_lifespan'], row['q90_lifespan'],
        row['max_lifespan']
    ]
    boxplot_data.append(artificial_data)

bp = plt.boxplot(boxplot_data, labels=categories, patch_artist=True)
for patch in bp['boxes']:
    patch.set_facecolor('#627EEA')
    patch.set_alpha(0.7)

for element in ['medians']:
    plt.setp(bp[element], color='black', linewidth=2)

plt.ylabel('Lifespan (blocks)', fontsize=14)
plt.xlabel('Contract Size Category', fontsize=14)
plt.title('Lifespan Distribution by Size Category', fontsize=16, fontweight='bold')
plt.xticks(rotation=45, ha='right', fontsize=12)
plt.yticks(fontsize=12)
plt.yscale('log')

plt.show()

# Print detailed analysis
print("\n=== Detailed Analysis by Size Category ===")
for _, row in contract_size_category_df.iterrows():
    print(f"\n{row['size_category']}:")
    print(f"  Total Contracts: {row['contract_count']:,}")
    print(f"  Code Size Range: {row['min_code_size']}-{row['max_code_size']} bytes")
    print(f"  Average Code Size: {row['avg_code_size']:.1f} bytes")
    print(f"  Lifespan Statistics:")
    print(f"    Min: {row['min_lifespan']} blocks")
    print(f"    25th Percentile: {row['q25_lifespan']:.0f} blocks")
    print(f"    Median: {row['median_lifespan']:.0f} blocks")
    print(f"    75th Percentile: {row['q75_lifespan']:.0f} blocks")
    print(f"    90th Percentile: {row['q90_lifespan']:.0f} blocks")
    print(f"    95th Percentile: {row['q95_lifespan']:.0f} blocks")
    print(f"    99th Percentile: {row['q99_lifespan']:.0f} blocks")
    print(f"    Max: {row['max_lifespan']} blocks")
    print(f"    Average: {row['avg_lifespan']:.1f} blocks")
    print(f"  Zero Lifespan: {row['zero_lifespan_count']:,} contracts ({row['zero_lifespan_percentage']:.1f}%)")

# Calculate percentage distribution across size categories
total_contracts = contract_size_category_df['contract_count'].sum()
print(f"\n=== Size Category Distribution ===")
print(f"Total Contracts Analyzed: {total_contracts:,}")
for _, row in contract_size_category_df.iterrows():
    percentage = (row['contract_count'] / total_contracts) * 100
    print(f"{row['size_category']}: {row['contract_count']:,} contracts ({percentage:.1f}%)")

# %% [markdown]
# ## Q3.2: Storage Pattern Analysis for Hot/Cold/Dead Classification
# 
# Analyze storage access patterns to classify state as active, dormant, or dead.

# %%
# Contract Size vs Lifespan Analysis
query_contract_size_analysis = """
WITH contract_lifespan AS (
    SELECT 
        c.contract_address,
        c.n_code_bytes,
        al.lifespan,
        CASE 
            WHEN c.n_code_bytes = 0 THEN 'Empty Contract'
            WHEN c.n_code_bytes <= 100 THEN 'Tiny (<=100 bytes)'
            WHEN c.n_code_bytes <= 1000 THEN 'Small (101-1000 bytes)'
            WHEN c.n_code_bytes <= 10000 THEN 'Medium (1K-10K bytes)'
            WHEN c.n_code_bytes <= 100000 THEN 'Large (10K-100K bytes)'
            ELSE 'Very Large (>100K bytes)'
        END as size_category
    FROM default.canonical_execution_contracts FINAL c
    INNER JOIN default.accounts_lifespan FINAL al
        ON c.contract_address = al.address
    WHERE al.lifespan > 0
)
SELECT 
    size_category,
    COUNT(*) as contract_count,
    AVG(lifespan) as avg_lifespan,
    MEDIAN(lifespan) as median_lifespan,
    quantile(0.90)(lifespan) as p90_lifespan,
    AVG(n_code_bytes) as avg_code_size
FROM contract_lifespan
GROUP BY size_category
ORDER BY 
    CASE 
        WHEN size_category = 'Empty Contract' THEN 1
        WHEN size_category = 'Tiny (<=100 bytes)' THEN 2
        WHEN size_category = 'Small (101-1000 bytes)' THEN 3
        WHEN size_category = 'Medium (1K-10K bytes)' THEN 4
        WHEN size_category = 'Large (10K-100K bytes)' THEN 5
        ELSE 6
    END
"""

contract_size_analysis = %sql $query_contract_size_analysis
contract_size_analysis_df = contract_size_analysis.DataFrame()
print("Contract Size vs Lifespan Analysis:")
contract_size_analysis_df

# %%
# Q3.2: Storage Access Pattern Analysis
# Analyze storage slots by their access frequency and patterns
query_storage_patterns = """
WITH storage_access_counts AS (
    SELECT 
        sl.address,
        sl.slot,
        sl.lifespan,
        -- Count reads and writes for each storage slot
        COALESCE(r.read_count, 0) as read_count,
        COALESCE(w.write_count, 0) as write_count
    FROM default.storage_lifespan FINAL sl
    LEFT JOIN (
        SELECT 
            contract_address as address,
            slot,
            COUNT(*) as read_count
        FROM default.canonical_execution_storage_reads FINAL
        GROUP BY contract_address, slot
        LIMIT 500000  -- Sample for performance
    ) r ON sl.address = r.address AND sl.slot = r.slot
    LEFT JOIN (
        SELECT 
            address,
            slot,
            COUNT(*) as write_count
        FROM default.canonical_execution_storage_diffs FINAL
        GROUP BY address, slot
        LIMIT 500000  -- Sample for performance  
    ) w ON sl.address = w.address AND sl.slot = w.slot
    WHERE sl.lifespan > 0
    LIMIT 100000  -- Sample for performance
)
SELECT 
    CASE 
        WHEN read_count = 0 AND write_count <= 1 THEN 'Dead (Write-Once, Never Read)'
        WHEN read_count + write_count = 1 THEN 'Single Access'
        WHEN read_count + write_count <= 5 THEN 'Cold (2-5 accesses)'
        WHEN read_count + write_count <= 20 THEN 'Warm (6-20 accesses)'
        WHEN read_count + write_count <= 100 THEN 'Hot (21-100 accesses)'
        ELSE 'Very Hot (>100 accesses)'
    END as access_pattern,
    COUNT(*) as slot_count,
    AVG(lifespan) as avg_lifespan,
    MEDIAN(lifespan) as median_lifespan,
    AVG(read_count) as avg_reads,
    AVG(write_count) as avg_writes
FROM storage_access_counts
GROUP BY access_pattern
ORDER BY 
    CASE 
        WHEN access_pattern = 'Dead (Write-Once, Never Read)' THEN 1
        WHEN access_pattern = 'Single Access' THEN 2
        WHEN access_pattern = 'Cold (2-5 accesses)' THEN 3
        WHEN access_pattern = 'Warm (6-20 accesses)' THEN 4
        WHEN access_pattern = 'Hot (21-100 accesses)' THEN 5
        ELSE 6
    END
"""

storage_patterns = %sql $query_storage_patterns
storage_patterns_df = storage_patterns.DataFrame()
print("Storage Access Pattern Analysis:")
storage_patterns_df

# %%
# Statistical distribution analysis functions

def analyze_power_law_distribution(data, name="Data"):
    """
    Test if data follows a power law distribution
    """
    from scipy.optimize import curve_fit
    import powerlaw
    
    print(f"\n=== Power Law Analysis for {name} ===")
    
    # Remove zeros and create frequency distribution
    data_clean = data[data > 0]
    
    if len(data_clean) == 0:
        print("No valid data points for analysis")
        return
    
    # Basic statistics
    print(f"Sample size: {len(data_clean):,}")
    print(f"Mean: {data_clean.mean():.2f}")
    print(f"Median: {data_clean.median():.2f}")
    print(f"Min: {data_clean.min()}")
    print(f"Max: {data_clean.max():,}")
    
    # Fit power law using powerlaw package
    try:
        fit = powerlaw.Fit(data_clean, discrete=True)
        print(f"Power law exponent (alpha): {fit.alpha:.3f}")
        print(f"Power law xmin: {fit.xmin}")
        print(f"Kolmogorov-Smirnov statistic: {fit.D:.4f}")
        
        # Compare to other distributions
        R_exp, p_exp = fit.distribution_compare('power_law', 'exponential')
        R_ln, p_ln = fit.distribution_compare('power_law', 'lognormal')
        
        print(f"Power law vs Exponential: R={R_exp:.3f}, p={p_exp:.3f}")
        print(f"Power law vs Lognormal: R={R_ln:.3f}, p={p_ln:.3f}")
        
        if R_exp > 0:
            print("Power law preferred over exponential")
        else:
            print("Exponential preferred over power law")
            
        if R_ln > 0:
            print("Power law preferred over lognormal")
        else:
            print("Lognormal preferred over power law")
            
    except Exception as e:
        print(f"Power law fitting failed: {e}")
    
    return data_clean

def create_distribution_analysis_plots(account_data, storage_data):
    """
    Create comprehensive distribution analysis plots
    """
    fig, axes = plt.subplots(2, 3, figsize=(18, 12))
    
    # Account lifespan histogram (log scale)
    axes[0,0].hist(account_data, bins=50, alpha=0.7, density=True)
    axes[0,0].set_xlabel('Account Lifespan (blocks)')
    axes[0,0].set_ylabel('Density')
    axes[0,0].set_title('Account Lifespan Distribution')
    axes[0,0].set_yscale('log')
    axes[0,0].set_xscale('log')
    
    # Account CCDF (Complementary CDF)
    sorted_account = np.sort(account_data)
    ccdf_account = 1 - np.arange(1, len(sorted_account)+1) / len(sorted_account)
    axes[0,1].loglog(sorted_account, ccdf_account, 'b-', alpha=0.7)
    axes[0,1].set_xlabel('Account Lifespan (blocks)')
    axes[0,1].set_ylabel('P(X ≥ x)')
    axes[0,1].set_title('Account Lifespan CCDF')
    axes[0,1].grid(True, alpha=0.3)
    
    # Account Q-Q plot vs exponential
    from scipy.stats import expon
    account_sample = np.random.choice(account_data, min(1000, len(account_data)), replace=False)
    stats.probplot(account_sample, dist=expon, plot=axes[0,2])
    axes[0,2].set_title('Account Lifespan Q-Q Plot (vs Exponential)')
    
    # Storage lifespan histogram (log scale)  
    axes[1,0].hist(storage_data, bins=50, alpha=0.7, density=True, color='orange')
    axes[1,0].set_xlabel('Storage Lifespan (blocks)')
    axes[1,0].set_ylabel('Density')
    axes[1,0].set_title('Storage Lifespan Distribution')
    axes[1,0].set_yscale('log')
    axes[1,0].set_xscale('log')
    
    # Storage CCDF
    sorted_storage = np.sort(storage_data)
    ccdf_storage = 1 - np.arange(1, len(sorted_storage)+1) / len(sorted_storage)
    axes[1,1].loglog(sorted_storage, ccdf_storage, 'orange', alpha=0.7)
    axes[1,1].set_xlabel('Storage Lifespan (blocks)')
    axes[1,1].set_ylabel('P(X ≥ x)')
    axes[1,1].set_title('Storage Lifespan CCDF')
    axes[1,1].grid(True, alpha=0.3)
    
    # Storage Q-Q plot vs exponential
    storage_sample = np.random.choice(storage_data, min(1000, len(storage_data)), replace=False)
    stats.probplot(storage_sample, dist=expon, plot=axes[1,2])
    axes[1,2].set_title('Storage Lifespan Q-Q Plot (vs Exponential)')
    
    plt.tight_layout()
    plt.savefig('distribution_analysis.png', dpi=300, bbox_inches='tight')
    plt.show()

print("Statistical analysis functions ready.")

# %% [markdown]
# ## Statistical Analysis and Distribution Fitting
# 
# Advanced statistical analysis to identify the underlying distributions of state lifespans.

# %%
# Optimized visualization functions using binned data

def create_binned_histogram(df, title, xlabel="Lifespan (blocks)", ylabel="Count"):
    """Create histogram using pre-binned data for better performance"""
    plt.figure(figsize=(12, 6))
    
    # Use the lifespan_category data which is already binned
    if 'lifespan_category' in df.columns:
        plt.bar(range(len(df)), df['account_count'] if 'account_count' in df.columns else df['storage_count'], 
                alpha=0.7, edgecolor='black')
        plt.xticks(range(len(df)), df['lifespan_category'], rotation=45)
        plt.ylabel('Count')
    else:
        # For raw distribution data, create logarithmic bins
        bins = np.logspace(0, np.log10(df['lifespan'].max()), 50)
        bin_centers = (bins[:-1] + bins[1:]) / 2
        counts, _ = np.histogram(df['lifespan'], bins=bins, weights=df['count'])
        
        plt.bar(bin_centers, counts, width=np.diff(bins), alpha=0.7, edgecolor='black')
        plt.xscale('log')
        plt.xlabel(xlabel)
        plt.ylabel(ylabel)
    
    plt.title(title)
    plt.yscale('log')
    plt.tight_layout()
    plt.show()

def create_lifespan_comparison_chart(account_buckets_df, storage_buckets_df):
    """Compare account vs storage lifespan distributions using binned data"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))
    
    # Account lifespan distribution
    ax1.barh(account_buckets_df['lifespan_category'], account_buckets_df['percentage'])
    ax1.set_xlabel('Percentage of Accounts (%)')
    ax1.set_title('Account Lifespan Distribution')
    ax1.set_xlim(0, 100)
    
    # Storage lifespan distribution  
    ax2.barh(storage_buckets_df['lifespan_category'], storage_buckets_df['percentage'])
    ax2.set_xlabel('Percentage of Storage Slots (%)')
    ax2.set_title('Storage Slot Lifespan Distribution')
    ax2.set_xlim(0, 100)
    
    plt.tight_layout()
    plt.savefig('lifespan_comparison.png', dpi=300, bbox_inches='tight')
    plt.show()

def create_temporal_evolution_chart(temporal_df):
    """Show how lifespan patterns evolved over time"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))
    
    # Average lifespan by era
    ax1.bar(temporal_df['creation_era'], temporal_df['avg_lifespan'])
    ax1.set_ylabel('Average Lifespan (blocks)')
    ax1.set_title('Average Account Lifespan by Era')
    ax1.tick_params(axis='x', rotation=45)
    
    # Account count by era
    ax2.bar(temporal_df['creation_era'], temporal_df['account_count'])
    ax2.set_ylabel('Account Count')
    ax2.set_title('Account Creation by Era')
    ax2.tick_params(axis='x', rotation=45)
    
    plt.tight_layout()
    plt.savefig('temporal_evolution.png', dpi=300, bbox_inches='tight')
    plt.show()

def create_contract_analysis_chart(contract_df, size_df):
    """Visualize contract vs EOA differences and size patterns"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))
    
    # Contract vs EOA comparison
    metrics = ['avg_lifespan', 'median_lifespan', 'q90_lifespan']
    x = range(len(contract_df))
    width = 0.25
    
    for i, metric in enumerate(metrics):
        ax1.bar([j + i*width for j in x], contract_df[metric], 
                width, label=metric.replace('_', ' ').title())
    
    ax1.set_xlabel('Account Type')
    ax1.set_ylabel('Lifespan (blocks)')
    ax1.set_title('Contract vs EOA Lifespan Comparison')
    ax1.set_xticks([j + width for j in x])
    ax1.set_xticklabels(contract_df['account_type'])
    ax1.legend()
    ax1.set_yscale('log')
    
    # Contract size vs lifespan
    ax2.scatter(size_df['avg_code_size'], size_df['avg_lifespan'], 
                s=size_df['contract_count']/100, alpha=0.6)
    ax2.set_xlabel('Average Code Size (bytes)')
    ax2.set_ylabel('Average Lifespan (blocks)')
    ax2.set_title('Contract Size vs Lifespan')
    ax2.set_xscale('log')
    ax2.set_yscale('log')
    
    # Add labels for each point
    for i, row in size_df.iterrows():
        ax2.annotate(row['size_category'], 
                    (row['avg_code_size'], row['avg_lifespan']),
                    xytext=(5, 5), textcoords='offset points', fontsize=8)
    
    plt.tight_layout()
    plt.savefig('contract_analysis.png', dpi=300, bbox_inches='tight')
    plt.show()

def create_storage_patterns_chart(patterns_df):
    """Visualize storage access patterns"""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))
    
    # Storage pattern distribution
    ax1.pie(patterns_df['slot_count'], labels=patterns_df['access_pattern'], autopct='%1.1f%%')
    ax1.set_title('Distribution of Storage Access Patterns')
    
    # Access pattern vs lifespan
    ax2.bar(patterns_df['access_pattern'], patterns_df['avg_lifespan'])
    ax2.set_ylabel('Average Lifespan (blocks)')
    ax2.set_title('Storage Access Pattern vs Lifespan')
    ax2.tick_params(axis='x', rotation=45)
    ax2.set_yscale('log')
    
    plt.tight_layout()
    plt.savefig('storage_patterns.png', dpi=300, bbox_inches='tight')
    plt.show()

print("Optimized visualization functions ready - using binned data for better performance.")

# %%
# Example of how to call visualization functions after running queries
# (Uncomment and run after executing the analysis queries above)

# create_lifespan_comparison_chart(lifespan_buckets_df, storage_buckets_df)
# create_temporal_evolution_chart(temporal_accounts_df) 
# create_contract_analysis_chart(contract_analysis_df, contract_size_analysis_df)
# create_storage_patterns_chart(storage_patterns_df)

print("Run the query cells above first, then uncomment and execute the visualization calls.")

# %% [markdown]
# ## Research Findings Summary
# 
# After running the analysis queries above, use this section to generate visualizations and summarize key findings for the research post.
