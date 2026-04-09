import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config:
    # API Keys
    FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")
    ALPHA_VANTAGE_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
    REDDIT_CLIENT_ID = os.getenv("REDDIT_CLIENT_ID")
    REDDIT_CLIENT_SECRET = os.getenv("REDDIT_CLIENT_SECRET")
    REDDIT_USER_AGENT = os.getenv("REDDIT_USER_AGENT", "vectorforge:v0.1.0")
    GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")

    # Redpanda/Kafka Configuration
    REDPANDA_BROKER = os.getenv("REDPANDA_BROKER", "localhost:9092")
    KAFKA_TOPIC_RAW_DOCS = "raw_finance_docs"

    # SQLite
    SQLITE_DB_PATH = os.getenv("SQLITE_DB_PATH", "data/vectorforge.db")
    
    # ChromaDB
    CHROMA_DB_PATH = os.getenv("CHROMA_DB_PATH", "data/vector_db")

config = Config()
