# %%
"""
Ethereum State Lifespan Analysis - Main Execution Script

This script orchestrates the complete analysis workflow by using modular components:
- Database connection and table setup
- Data analysis and queries  
- Visualization and reporting

Usage: Run each cell individually or execute the entire script
"""

# Import all modules
from table_manager import setup_all_tables
from data_analysis import *
from visualization import *
import pandas as pd

print("=== Ethereum State Lifespan Analysis ===")
print("Setting up database tables and running analysis...")

# %%
# Test database connection
print("\n=== Testing Database Connection ===")
try:
    test_result = test_connection()
    print(f"✓ Database connection successful. Max block: {test_result['max(block_number)'].iloc[0]:,}")
except Exception as e:
    print(f"✗ Database connection failed: {e}")
    exit(1)

# %%
# Setup all required tables
print("\n=== Setting Up Tables ===")
setup_all_tables()

# %%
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

# %%
# Analyze zero lifespan accounts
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

# %%
# Get and plot distribution data
print("\n=== Creating Distribution Plots ===")

# EOA Distribution
eoa_dist_df = get_distribution_data("eoa")
plot_distribution_histogram(eoa_dist_df, "EOA Account Lifespan Distribution", "EOA Accounts", '#627EEA')

# Contract Distribution
contract_dist_df = get_distribution_data("contracts")
plot_distribution_histogram(contract_dist_df, "Contract Account Lifespan Distribution", "Contract Accounts", '#ff6b35')

# %%
# Temporal analysis by era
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

# %%
# Create temporal boxplots
print("\n=== Creating Temporal Boxplots ===")

create_boxplot_from_quantiles(temporal_contracts_df, "Contract Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_eoa_df, "EOA Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc20_df, "ERC20 Lifespan by Ethereum Network Upgrades")
create_boxplot_from_quantiles(temporal_erc721_df, "ERC721 Lifespan by Ethereum Network Upgrades")

# %%
# Accounts per block comparison
print("\n=== Creating Accounts per Block Comparison ===")

plot_accounts_per_block_comparison(temporal_contracts_df, temporal_eoa_df)
print_summary_statistics(temporal_contracts_df, temporal_eoa_df)

# %%
# Zero lifespan timeline analysis
print("\n=== Zero Lifespan Timeline Analysis ===")

zero_contracts_timeline_df = get_zero_lifespan_timeline_analysis("contracts", "contracts")
print("Contracts Zero Lifespan Analysis by Era:")
print(zero_contracts_timeline_df)

zero_eoa_timeline_df = get_zero_lifespan_timeline_analysis("eoa", "eoas")
print("\nEOAs Zero Lifespan Analysis by Era:")
print(zero_eoa_timeline_df)

# %%
# Plot zero lifespan timelines
print("\n=== Creating Zero Lifespan Timeline Plots ===")

plot_zero_lifespan_timeline(zero_contracts_timeline_df, "Contracts")
plot_zero_lifespan_timeline(zero_eoa_timeline_df, "EOAs")

# %%
print("\n" + "="*50)
print("2. CONTRACT SIZE ANALYSIS")
print("="*50)

# Contract size analysis
print("\n=== Contract Size Analysis ===")
contract_size_df = get_contract_size_analysis()
print("Contract Size Category Analysis Results:")
print(contract_size_df)

# %%
# Plot contract size analysis
print("\n=== Creating Contract Size Analysis Plot ===")
plot_contract_size_stacked_bar(contract_size_df)

# %%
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

# %%
# Contract storage usage analysis
print("\n=== Contract Storage Usage Analysis ===")
storage_usage_df = get_contracts_storage_usage()
print(f"Contracts with storage slots: {storage_usage_df['contracts_with_storage_slots'].values[0]:,}")
print(f"Contracts without storage slots: {storage_usage_df['contracts_without_storage_slots'].values[0]:,}")

total_contracts_storage = storage_usage_df['count'].values[0]
with_storage = storage_usage_df['contracts_with_storage_slots'].values[0]
without_storage = storage_usage_df['contracts_without_storage_slots'].values[0]

print(f"Percentage with storage: {with_storage/total_contracts_storage*100:.2f}%")
print(f"Percentage without storage: {without_storage/total_contracts_storage*100:.2f}%")

# %%
# Plot storage usage pie chart
print("\n=== Creating Storage Usage Pie Chart ===")
plot_storage_usage_pie_chart(storage_usage_df)
print_storage_usage_summary(storage_usage_df)

# %%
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

# %%
# Filter and analyze storage data
combined_tokens_filtered = combined_tokens_df.dropna(subset=['total_storage_slots'])
print(f"\nContracts with storage data: {len(combined_tokens_filtered):,}")
print(f"Contracts without storage data: {len(combined_tokens_df) - len(combined_tokens_filtered):,}")

# %%
# Create token storage boxplots
print("\n=== Creating Token Storage Boxplots ===")
plot_token_storage_boxplot(combined_tokens_df)
print_token_storage_statistics(combined_tokens_df)

# %%
# Create token slot lifespan boxplots
print("\n=== Creating Token Slot Lifespan Boxplots ===")

combined_tokens_q50_filtered = combined_tokens_df.dropna(subset=['q50_slot_lifespan'])
print(f"Contracts with q50_slot_lifespan data: {len(combined_tokens_q50_filtered):,}")
print(f"Contracts without q50_slot_lifespan data: {len(combined_tokens_df) - len(combined_tokens_q50_filtered):,}")

plot_token_slot_lifespan_boxplot(combined_tokens_df)

# %%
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