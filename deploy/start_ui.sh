#!/bin/sh
set -e
echo "Initialising DuckDB..."
python tools/create_duckdb.py --load-live --db /data/sentinel.duckdb
echo "Starting Streamlit..."
exec streamlit run app.py --server.port=8501 --server.address=0.0.0.0 --server.headless=true
