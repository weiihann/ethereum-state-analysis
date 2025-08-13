# %%
"""
Ethereum State Lifespan Analysis - Refactored Script

This is the refactored version of the original analysis.py that now uses modular components.
The script has been broken down into:
- config.py: Database configuration and settings
- database_utils.py: Database utility functions
- table_manager.py: Table creation and management
- data_analysis.py: Analysis queries and data processing
- visualization.py: Plotting and visualization functions
- main.py: Complete workflow orchestration

For the complete analysis workflow, run main.py instead.
This file now serves as a compatibility layer and demonstration of the modular approach.
"""

# Import all modular components
from config import *
from database_utils import *
from table_manager import *
from data_analysis import *
from visualization import *

print("=== Ethereum State Lifespan Analysis (Modular) ===")
print("This script has been refactored into modular components.")
print("Individual modules:")
print("- config.py: Database configuration")
print("- database_utils.py: Database utilities")
print("- table_manager.py: Table management")
print("- data_analysis.py: Analysis functions")
print("- visualization.py: Plotting functions")
print("- main.py: Complete workflow")
print("\nFor the complete analysis, run main.py")

# %%
# Test basic functionality to ensure all modules work
print("\n=== Testing Modular Components ===")

# Test database connection
try:
    test_result = test_connection()
    print(f"✓ Database connection works: {test_result.shape[0]} row(s) returned")
except Exception as e:
    print(f"✗ Database connection test failed: {e}")

# Test configuration
print(f"✓ Database URL configured: {DB_URL[:50]}...")
print(f"✓ Current max block setting: {CURRENT_MAX_BLOCK:,}")

# Test table utilities
try:
    count = check_table_exists_and_count("contracts")
    print(f"✓ Table utilities work: contracts table has {count:,} rows")
except Exception as e:
    print(f"✗ Table utilities test failed: {e}")

print("\n✓ All modular components loaded successfully!")
print("\nTo run the complete analysis workflow:")
print("1. Execute main.py for the full analysis")
print("2. Or use individual functions from the imported modules")
print("3. Or run specific analysis sections as needed")

# %%
# Example of using individual modules
print("\n=== Example: Using Individual Modules ===")

# Example 1: Get basic contract statistics
print("\nExample 1: Getting contract statistics using data_analysis module")
try:
    stats = get_contract_stats()
    print(f"Total contracts: {stats['total_contracts'].iloc[0]:,}")
    print(f"Average lifespan: {stats['avg_lifespan'].iloc[0]:.2f} blocks")
except Exception as e:
    print(f"Could not get stats (table may not exist): {e}")

# Example 2: Check table status using table management utilities
print("\nExample 2: Checking table status using table_manager utilities")
tables_to_check = ["contracts", "eoa", "erc20_contracts", "erc721_contracts"]
for table in tables_to_check:
    try:
        count = check_table_exists_and_count(table)
        status = "exists" if count > 0 else "empty/missing"
        print(f"  {table}: {status} ({count:,} rows)")
    except Exception as e:
        print(f"  {table}: error checking ({e})")

print("\n=== Modular Analysis Complete ===")
print("The original monolithic script has been successfully refactored!")
print("Each component is now independently testable and reusable.")
