"""
config.py
---------
Centralised database connection configuration.
Loads credentials from the .env file so no secrets
are hard-coded in source code (GDPR / security best practice).
"""

import os
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import RealDictCursor

load_dotenv()

DB_CONFIG = {
    "host":     os.getenv("DB_HOST",     "localhost"),
    "port":     int(os.getenv("DB_PORT", "5432")),
    "dbname":   os.getenv("DB_NAME",     "banking_pipeline"),
    "user":     os.getenv("DB_USER",     "pipeline_user"),
    "password": os.getenv("DB_PASSWORD", "pipeline_pass"),
}


def get_connection():
    """
    Return a live psycopg2 connection using the project config.
    Caller is responsible for closing the connection.
    """
    return psycopg2.connect(**DB_CONFIG)


def get_dict_connection():
    """
    Same as get_connection() but rows are returned as dictionaries
    via RealDictCursor — convenient for Pandas / Streamlit.
    """
    conn = psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)
    return conn
