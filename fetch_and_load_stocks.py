"""
Stock Data Fetching and Loading Script
Fetches daily stock market data from Alpha Vantage API and stores in PostgreSQL
This script is called by the Airflow DAG
"""

import os
import json
import logging
import sys
from datetime import datetime

import psycopg2
import requests

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Alpha Vantage API configuration
API_URL = "https://www.alphavantage.co/query"
API_TIMEOUT = 30  # seconds

def get_env(var_name: str, default=None, required: bool = False) -> str:
    """
    Safely retrieve environment variables.

    Args:
        var_name: Name of environment variable
        default: Default value if not found
        required: If True, raise error if variable not found

    Returns:
        Environment variable value or default

    Raises:
        RuntimeError: If required variable is not found
    """
    value = os.getenv(var_name, default)
    if required and not value:
        raise RuntimeError(f"Missing required environment variable: {var_name}")
    return value

def fetch_stock_data(symbol: str, api_key: str) -> dict:
    """
    Fetch daily stock data from Alpha Vantage API.

    Args:
        symbol: Stock ticker symbol (e.g., 'AAPL')
        api_key: Alpha Vantage API key

    Returns:
        Dictionary containing time series data with OHLCV values

    Raises:
        RuntimeError: If API call fails or response is invalid
        requests.RequestException: If network request fails
    """
    try:
        logger.info(f"Fetching stock data for {symbol} from Alpha Vantage...")

        params = {
            "function": "TIME_SERIES_DAILY",
            "symbol": symbol,
            "apikey": api_key,
            "outputsize": "full"  # Get last 20+ years of data
        }

        response = requests.get(API_URL, params=params, timeout=API_TIMEOUT)
        response.raise_for_status()  # Raise exception for bad status codes

        data = response.json()

        # Check for API errors
        if "Error Message" in data:
            raise RuntimeError(f"API Error: {data['Error Message']}")

        if "Note" in data:
            raise RuntimeError(f"API Rate Limit: {data['Note']}")

        # Check for valid data
        if "Time Series (Daily)" not in data:
            logger.warning(f"Unexpected API response: {json.dumps(data)[:500]}")
            raise RuntimeError(
                f"No 'Time Series (Daily)' in response for {symbol}. "
                "Check symbol spelling or API quota."
            )

        time_series = data["Time Series (Daily)"]
        if not time_series:
            raise RuntimeError(f"Empty time series data for {symbol}")

        logger.info(f"✓ Successfully fetched data for {symbol} ({len(time_series)} records)")
        return time_series

    except requests.exceptions.Timeout:
        logger.error(f"Request timeout after {API_TIMEOUT}s")
        raise RuntimeError(f"API request timed out")
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error: {e}")
        raise RuntimeError(f"Network error fetching stock data: {e}")
    except json.JSONDecodeError as e:
        logger.error(f"JSON decode error: {e}")
        raise RuntimeError(f"Invalid JSON response from API: {e}")

def get_latest_bar(time_series: dict) -> tuple:
    """
    Extract the most recent trading day's OHLCV data from time series.

    Args:
        time_series: Dictionary with dates as keys and OHLCV as values

    Returns:
        Tuple of (date_string, bar_data)

    Raises:
        RuntimeError: If time series is empty
    """
    try:
        if not time_series:
            raise RuntimeError("Empty time series data")

        # Get most recent date (first key when sorted descending)
        latest_date = sorted(time_series.keys())[-1]
        bar = time_series[latest_date]

        logger.info(f"Latest bar: {latest_date}")
        logger.debug(f"  Open: {bar.get('1. open')}")
        logger.debug(f"  High: {bar.get('2. high')}")
        logger.debug(f"  Low: {bar.get('3. low')}")
        logger.debug(f"  Close: {bar.get('4. close')}")
        logger.debug(f"  Volume: {bar.get('5. volume')}")

        return latest_date, bar

    except (ValueError, KeyError) as e:
        logger.error(f"Error parsing time series: {e}")
        raise RuntimeError(f"Invalid time series format: {e}")

def validate_bar_data(bar: dict, date_str: str) -> bool:
    """
    Validate that bar data has required OHLCV fields.

    Args:
        bar: Dictionary containing OHLCV data
        date_str: Date string for logging

    Returns:
        True if all required fields present

    Raises:
        RuntimeError: If required fields are missing
    """
    required_fields = ["1. open", "2. high", "3. low", "4. close", "5. volume"]
    missing_fields = [f for f in required_fields if f not in bar]

    if missing_fields:
        logger.error(
            f"Missing OHLCV fields for {date_str}: {', '.join(missing_fields)}"
        )
        raise RuntimeError(f"Incomplete OHLCV data for {date_str}")

    # Check for empty/null values
    empty_fields = [f for f in required_fields if not bar[f] or bar[f] == "0"]
    if empty_fields:
        logger.warning(
            f"Empty values for {date_str}: {', '.join(empty_fields)}"
        )

    return True

def upsert_stock_price(conn, symbol: str, date_str: str, bar: dict) -> int:
    """
    Insert or update stock price record in PostgreSQL.

    Args:
        conn: psycopg2 database connection
        symbol: Stock ticker symbol
        date_str: Date of the price (YYYY-MM-DD format)
        bar: Dictionary containing OHLCV data

    Returns:
        Number of rows inserted (1 on success)

    Raises:
        psycopg2.Error: If database operation fails
    """
    try:
        # Parse date string to timestamp
        ts = datetime.strptime(date_str, "%Y-%m-%d")

        # Extract OHLCV values (handle missing data gracefully)
        open_price = bar.get("1. open")
        high_price = bar.get("2. high")
        low_price = bar.get("3. low")
        close_price = bar.get("4. close")
        volume = bar.get("5. volume")

        logger.info(
            f"Inserting: {symbol} on {date_str} - "
            f"O:{open_price} H:{high_price} L:{low_price} C:{close_price} V:{volume}"
        )

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stock_prices 
                (symbol, price_timestamp, open, high, low, close, volume)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (symbol, ts, open_price, high_price, low_price, close_price, volume),
            )

        conn.commit()
        logger.info(f"✓ Successfully inserted record for {symbol} on {date_str}")
        return 1

    except ValueError as e:
        logger.error(f"Date parsing error: {e}")
        raise RuntimeError(f"Invalid date format {date_str}: {e}")
    except psycopg2.IntegrityError as e:
        logger.warning(f"Integrity error (possible duplicate): {e}")
        conn.rollback()
        return 0
    except psycopg2.DatabaseError as e:
        logger.error(f"Database error: {e}")
        conn.rollback()
        raise RuntimeError(f"Database error during insert: {e}")

def main():
    """
    Main pipeline execution function.
    Orchestrates the fetch -> validate -> load workflow.
    """
    try:
        logger.info("=" * 60)
        logger.info("Stock Pipeline Started")
        logger.info("=" * 60)

        # Get configuration from environment
        symbol = get_env("STOCK_SYMBOL", "AAPL")
        api_key = get_env("STOCK_API_KEY", required=True)

        db_user = get_env("POSTGRES_USER", required=True)
        db_pass = get_env("POSTGRES_PASSWORD", required=True)
        db_name = get_env("POSTGRES_DB", required=True)
        db_host = get_env("POSTGRES_HOST", "postgres")
        db_port = int(get_env("POSTGRES_PORT", "5432"))

        # Step 1: Fetch stock data
        logger.info(f"Step 1: Fetching data for {symbol}...")
        time_series = fetch_stock_data(symbol, api_key)

        # Step 2: Extract latest bar
        logger.info("Step 2: Extracting latest bar...")
        date_str, bar = get_latest_bar(time_series)

        # Step 3: Validate data
        logger.info("Step 3: Validating data...")
        validate_bar_data(bar, date_str)

        # Step 4: Connect to database
        logger.info("Step 4: Connecting to PostgreSQL...")
        conn = psycopg2.connect(
            dbname=db_name,
            user=db_user,
            password=db_pass,
            host=db_host,
            port=db_port,
            connect_timeout=10
        )
        logger.info("✓ Connected to PostgreSQL")

        # Step 5: Load data
        logger.info("Step 5: Loading data into database...")
        try:
            rows_inserted = upsert_stock_price(conn, symbol, date_str, bar)
            logger.info(f"✓ Inserted {rows_inserted} row(s)")
        finally:
            conn.close()
            logger.info("Database connection closed")

        logger.info("=" * 60)
        logger.info("Stock Pipeline Completed Successfully")
        logger.info("=" * 60)

    except RuntimeError as e:
        logger.error(f"Pipeline Error: {e}")
        sys.exit(1)
    except Exception as e:
        logger.exception(f"Unexpected error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
