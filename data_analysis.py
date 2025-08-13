# %%
import pandas as pd
import numpy as np
from database_utils import run_query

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

def get_temporal_analysis(table_name, account_type):
    """Get temporal analysis by era for any account type"""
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

def get_zero_lifespan_timeline_analysis(table_name, account_type):
    """Get zero lifespan analysis by timeline for any account type"""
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
        FROM default.{table_name}
    )
    SELECT 
        creation_era,
        block_start,
        block_end,
        (block_end - block_start + 1) as block_range,
        COUNT(*) as total_{account_type},
        COUNT(*) / (block_end - block_start + 1) as accounts_per_block,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as zero_lifespan_{account_type},
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*) as zero_lifespan_percentage,
        SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) / (block_end - block_start + 1) as zero_lifespan_accounts_per_block,
        COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END) as non_zero_lifespan_{account_type},
        (COUNT(*) - SUM(CASE WHEN lifespan = 0 THEN 1 ELSE 0 END)) / (block_end - block_start + 1) as non_zero_lifespan_accounts_per_block,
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
    return run_query(query)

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
    FROM default.storage_lifespan FINAL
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