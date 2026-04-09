from pydantic import BaseModel, HttpUrl, Field
from typing import Optional, Dict, Any, List
from datetime import datetime
import hashlib

class Document(BaseModel):
    id: str = Field(description="Unique identifier for the document, usually a SHA-256 hash of title+url")
    source: str = Field(description="Source of the document (e.g., 'finnhub', 'alpha_vantage', 'reddit')")
    title: str
    content: str
    url: Optional[str] = None
    ticker_symbols: List[str] = Field(default_factory=list, description="List of related stock tickers")
    published_at: datetime
    ingested_at: datetime = Field(default_factory=datetime.utcnow)
    sentiment_score: Optional[float] = Field(None, description="Pre-computed sentiment score if provided by source (-1.0 to 1.0)")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Any additional source-specific metadata")

    @classmethod
    def generate_id(cls, source: str, title: str, url: str = "") -> str:
        """Generates a stable, unique ID based on source, title, and url."""
        unique_string = f"{source}|{title}|{url}".encode('utf-8')
        return hashlib.sha256(unique_string).hexdigest()
