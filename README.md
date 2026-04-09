# 🛡️ VectorForge: AI-Ready Finance Knowledge Engine

![Architecture](https://img.shields.io/badge/Architecture-Data%20Engineering%20%2B%20AI-blue)
![Python](https://img.shields.io/badge/Python-3.10%2B-green)
![PySpark](https://img.shields.io/badge/PySpark-Batch%20Processing-orange)
![FastAPI](https://img.shields.io/badge/FastAPI-REST%20API-teal)

**VectorForge** is a scalable Data Engineering pipeline that ingests financial news, processes it via MapReduce (PySpark), embeds the content into vector space using HuggingFace Models, and stores it in ChromaDB for Semantic Search (RAG).

This project was built to demonstrate modern data engineering practices on consumer hardware (optimised for 8GB RAM Apple Silicon).

## 📊 High-Level Architecture

1. **Ingestion Layer:** Connects to Finnhub and AlphaVantage APIs to stream financial news. Data is validated via **Pydantic** strict schemas, and state is tracked via **SQLite** to prevent duplicates in future runs.
2. **Message Broker Layer:** Pulled data is pushed to a **Redpanda** (Kafka-compatible) topic, buffering data securely for downstream consumption.
3. **Processing Layer (PySpark):** A PySpark batch job (`local[*]`) mapped to your CPU cores reads from Redpanda. It performs multi-threaded Text Normalization and Recursive Text Chunking. 
4. **Vector Generation:** The clean chunks are returned to the Driver node where a local `SentenceTransformer` (`all-MiniLM-L6-v2`) embedder generates representations on the fly.
5. **Storage Layer:** Chunks and embeddings are upserted into an embedded **ChromaDB** vector database.
6. **API & Orchestration:** A **FastAPI** server provides a semantic search endpoint (`/search`). An **Airflow DAG** (`vectorforge_pipeline.py`) demonstrates how the daily batch jobs are intended to be orchestrated in production.
7. **Frontend UI:** A **Streamlit** dashboard allows visual inspection and manual querying of the AI Knowledge Graph.

---

## 🚀 Quickstart Guide

### 1. Prerequisites
- `docker` and `docker compose`
- Python 3.10+

### 2. Environment Setup

Copy the environment template and insert your free API keys for Finnhub and AlphaVantage:
```bash
cp .env.example .env
```

Install the python dependencies into a virtual environment:
```bash
python -m venv env
source env/bin/activate
pip install pyspark chromadb sentence-transformers langchain-text-splitters fastapi uvicorn pydantic beautifulsoup4 praw requests confluent-kafka python-dotenv streamlit
```

### 3. Start the Platform
We have bundled the Airflow Orchestration, FastAPI Backend, Redpanda infrastructure, and Streamlit Dashboard into a single background manager script.
```bash
./start.sh
```

- **Airflow:** Running in background on `http://localhost:8080` (Check `airflow_startup.log` for admin password).
- **Streamlit:** Runs automatically on `http://localhost:8501`.
- **FastAPI:** Exposes the VectorSearch engine on port 8000.

*(To shut down the servers, simply hit `Ctrl+C` in the terminal and background processes will cleanly terminate).*

---

## 🖥️ Streamlit Dashboard

To search the processed knowledge visually without interacting with Swagger endpoints:

1. Ensure the `make api` background server is running!
2. Open a new terminal and run:
```bash
make ui
# (or) python -m streamlit run src.vectorforge.dashboard.app.py
```
3. Open `http://localhost:8501` to start querying!

---

## 💼 Skills Demonstrated
- **Data Streaming:** Redpanda (Kafka).
- **Batch Processing:** Apache Spark (PySpark).
- **AI / NLP Integration:** HuggingFace `SentenceTransformers`, Local Embeddings.
- **Vector Databases:** ChromaDB.
- **Software Engineering:** OOP, Abstract Base Classes, Pydantic data validation.
- **Orchestration:** Apache Airflow DAG design.
