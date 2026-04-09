# VectorForge — AI-Ready Finance Knowledge Engine

![VectorForge Banner Placeholder](https://via.placeholder.com/1200x400?text=VectorForge)

> **VectorForge** is a scalable Data Engineering pipeline that ingests financial news, processes it intelligently (NLP chunking & embeddings), and builds a searchable Knowledge Base optimized for Retrieval-Augmented Generation (RAG).

Built on an 8GB-optimized stack, combining modern Data Engineering (Redpanda, PySpark, Airflow) with AI workflows (sentence-transformers, ChromaDB).

## 🚀 Features
- **Multi-Source Ingestion**: Pulls streaming data from Finnhub, Alpha Vantage, Reddit, and local PDFs.
- **Lightweight Event Streaming**: Uses Redpanda (C++ Kafka alternative) for low-overhead ingestion.
- **Intelligent Processing**: Implements 3 chunking strategies (Fixed, Recursive, Semantic) via `PySpark` for scalable NLP text prep.
- **Local Vector Search**: Embedded `sentence-transformers` models and `ChromaDB` for high-performance semantic search.
- **Pipeline Orchestration**: Scheduled and monitored via Apache Airflow.
- **Finance Search Engine UI**: A Streamlit dashboard to visualize pipeline health and query the vector space.

## 📐 Architecture

*(Architecture diagram coming soon in Phase 4)*

## 🛠️ Tech Stack
- **Language**: Python 3.10+
- **Ingestion**: Redpanda
- **Processing**: PySpark, `sentence-transformers`, `BeautifulSoup`
- **Storage**: ChromaDB (Vector), SQLite (Metadata)
- **Orchestration**: Airflow (Standalone)
- **API & UI**: FastAPI, Streamlit

---

*This project is currently under active development (Phase 1).*
