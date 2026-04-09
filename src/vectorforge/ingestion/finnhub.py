import requests
from typing import Iterator
from datetime import datetime, timedelta
import time
import logging

from src.vectorforge.models import Document
from src.vectorforge.config import config
from src.vectorforge.ingestion.base import BaseDataCollector

logger = logging.getLogger(__name__)

class FinnhubCollector(BaseDataCollector):
    def __init__(self):
        self.api_key = config.FINNHUB_API_KEY
        self.base_url = "https://finnhub.io/api/v1"
        if not self.api_key or self.api_key == "your_finnhub_api_key_here":
            raise ValueError("FINNHUB_API_KEY is missing or invalid in .env")

    @property
    def source_name(self) -> str:
        return "finnhub"

    def fetch_data(self, category: str = "general", min_id: int = 0) -> Iterator[Document]:
        """
        Fetches general market news.
        category can be: general, forex, crypto, merger.
        """
        endpoint = f"{self.base_url}/news"
        params = {
            "category": category,
            "minId": min_id,
            "token": self.api_key
        }

        try:
            response = requests.get(endpoint, params=params)
            response.raise_for_status()
            news_items = response.json()
            
            for item in news_items:
                # Basic validation
                if not item.get("headline") or not item.get("summary"):
                    continue

                published_at = datetime.fromtimestamp(item["datetime"])
                
                doc = Document(
                    id=Document.generate_id(self.source_name, item["headline"], item.get("url", "")),
                    source=self.source_name,
                    title=item["headline"],
                    content=item["summary"],
                    url=item.get("url"),
                    ticker_symbols=[item.get("related")] if item.get("related") else [],
                    published_at=published_at,
                    metadata={
                        "category": item.get("category"),
                        "source_domain": item.get("source"),
                        "original_id": item.get("id")
                    }
                )
                yield doc
                
        except Exception as e:
            logger.error(f"Error fetching data from Finnhub: {e}")

    def fetch_company_news(self, ticker: str, _from: str, to: str) -> Iterator[Document]:
        """
        Fetches news for a specific company between two dates (YYYY-MM-DD).
        """
        endpoint = f"{self.base_url}/company-news"
        params = {
            "symbol": ticker,
            "from": _from,
            "to": to,
            "token": self.api_key
        }

        try:
            response = requests.get(endpoint, params=params)
            response.raise_for_status()
            news_items = response.json()
            
            for item in news_items:
                if not item.get("headline") or not item.get("summary"):
                    continue

                published_at = datetime.fromtimestamp(item["datetime"])
                
                doc = Document(
                    id=Document.generate_id(self.source_name, item["headline"], item.get("url", "")),
                    source=self.source_name,
                    title=item["headline"],
                    content=item["summary"],
                    url=item.get("url"),
                    ticker_symbols=[ticker],
                    published_at=published_at,
                    metadata={
                        "category": item.get("category"),
                        "source_domain": item.get("source"),
                        "original_id": item.get("id")
                    }
                )
                yield doc
                
        except Exception as e:
            logger.error(f"Error fetching company news from Finnhub for {ticker}: {e}")
