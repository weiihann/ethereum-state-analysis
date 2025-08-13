# %%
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