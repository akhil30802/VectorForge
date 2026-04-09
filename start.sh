#!/bin/bash
set -e

# ==========================================
# VectorForge Startup Script
# ==========================================

echo "🛡️  Booting up VectorForge..."

# 1. Environment Config
if [ ! -f .env ]; then
    echo "⚠️  .env not found. Copying from .env.example..."
    cp .env.example .env
    echo "👉 Please inject your real API keys into .env (Finnhub / AlphaVantage) when you have a moment!"
fi

# 2. Start Message Broker Layer
echo "🐳 Starting Redpanda Infrastructure..."
docker compose up -d

# 3. Virtual Environment Check
if [ ! -d ".venv" ]; then
    echo "🐍 Creating virtual environment..."
    python3 -m venv .venv
fi

echo "📦 Installing and checking dependencies (this may take a moment)..."
source .venv/bin/activate
pip install -r requirement.txt -q

# 4. Airflow Setup
export AIRFLOW_HOME=$(pwd)
echo "💨 Starting Airflow Scheduler & Webserver..."
airflow standalone > airflow_startup.log 2>&1 &
AIRFLOW_PID=$!

echo "✅ Airflow started locally on port 8080. (Logs saving to airflow_startup.log)"

# 5. FastAPI Search Backend
echo "🌐 Starting FastAPI Semantic Search Server..."
python -m uvicorn src.vectorforge.api.search:app --port 8000 &
API_PID=$!

sleep 2 # Allow ports to open before binding frontend

# Trap Exit command to cleanly kill background processes when user hits Ctrl+C
function cleanup {
    echo ""
    echo "🛑 Shutting down VectorForge gracefully..."
    kill $API_PID
    kill $AIRFLOW_PID
    echo "✅ Backend safely terminated."
    exit
}
trap cleanup EXIT

# 6. Streamlit Frontend
echo "📊 Launching Streamlit Dashboard on port 8501..."
python -m streamlit run src.vectorforge.dashboard.app.py

