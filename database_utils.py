# %%
import pandas as pd
from sqlalchemy import text
from config import ENGINE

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