import requests
from typing import Iterator
import time
import logging
from datetime import datetime

from src.vectorforge.models import Document
from src.vectorforge.config import config
from src.vectorforge.ingestion.base import BaseDataCollector

logger = logging.getLogger(__name__)

class AlphaVantageCollector(BaseDataCollector):
    def __init__(self):
        self.api_key = config.ALPHA_VANTAGE_API_KEY
        self.base_url = "https://www.alphavantage.co/query"
        if not self.api_key or self.api_key == "your_alpha_vantage_api_key_here":
            raise ValueError("ALPHA_VANTAGE_API_KEY is missing or invalid in .env")

    @property
    def source_name(self) -> str:
        return "alpha_vantage"

    def fetch_data(self, tickers: str = None, topics: str = None, limit: int = 50) -> Iterator[Document]:
        """
        Fetches news sentiment data from Alpha Vantage.
        Can filter by tickers (e.g., 'AAPL,MSFT') or topics (e.g., 'technology,finance').
        """
        params = {
            "function": "NEWS_SENTIMENT",
            "apikey": self.api_key,
            "limit": limit
        }
        
        if tickers:
            params["tickers"] = tickers
        if topics:
            params["topics"] = topics

        try:
            response = requests.get(self.base_url, params=params)
            response.raise_for_status()
            data = response.json()
            
            # Alpha Vantage free tier limits to 25 requests per day
            if "Information" in data and "rate limit" in data["Information"].lower():
                logger.warning(f"Alpha Vantage rate limit reached: {data['Information']}")
                return

            feed = data.get("feed", [])
            
            for item in feed:
                # Parse datetime string like '20230215T143000'
                try:
                    published_at = datetime.strptime(item["time_published"], "%Y%m%dT%H%M%S")
                except ValueError:
                    published_at = datetime.utcnow()

                # Extract tickers from ticker_sentiment
                tickers_list = []
                for ts in item.get("ticker_sentiment", []):
                    if ts.get("ticker"):
                        tickers_list.append(ts["ticker"])

                # Alpha Vantage provides overall sentiment score
                sentiment_score = None
                try:
                    sentiment_score = float(item.get("overall_sentiment_score", 0))
                except (ValueError, TypeError):
                    pass

                doc = Document(
                    id=Document.generate_id(self.source_name, item["title"], item.get("url", "")),
                    source=self.source_name,
                    title=item["title"],
                    content=item["summary"],
                    url=item.get("url"),
                    ticker_symbols=tickers_list,
                    published_at=published_at,
                    sentiment_score=sentiment_score,
                    metadata={
                        "source_domain": item.get("source"),
                        "topics": [t.get("topic") for t in item.get("topics", [])],
                        "overall_sentiment_label": item.get("overall_sentiment_label")
                    }
                )
                yield doc
                
        except Exception as e:
            logger.error(f"Error fetching data from Alpha Vantage: {e}")
