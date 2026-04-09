import praw
from typing import Iterator
from datetime import datetime
import logging

from src.vectorforge.models import Document
from src.vectorforge.config import config
from src.vectorforge.ingestion.base import BaseDataCollector

logger = logging.getLogger(__name__)

class RedditCollector(BaseDataCollector):
    def __init__(self):
        self._reddit = None
        if config.REDDIT_CLIENT_ID and config.REDDIT_CLIENT_ID != "your_reddit_client_id_here":
            try:
                self._reddit = praw.Reddit(
                    client_id=config.REDDIT_CLIENT_ID,
                    client_secret=config.REDDIT_CLIENT_SECRET,
                    user_agent=config.REDDIT_USER_AGENT,
                )
            except Exception as e:
                logger.error(f"Failed to initialize Reddit client: {e}")
        else:
            logger.warning("Reddit credentials not configured. RedditCollector will yield no data.")

    @property
    def source_name(self) -> str:
        return "reddit"

    def fetch_data(self, subreddit_name: str = "finance", limit: int = 50) -> Iterator[Document]:
        """
        Fetches hot posts from a given subreddit.
        """
        if not self._reddit:
            return

        try:
            subreddit = self._reddit.subreddit(subreddit_name)
            for post in subreddit.hot(limit=limit):
                # Only ingest text posts (selfposts) or posts with significant text
                if not post.selftext and not post.title:
                    continue

                published_at = datetime.fromtimestamp(post.created_utc)
                content = post.selftext if post.selftext else post.title
                
                doc = Document(
                    id=Document.generate_id(self.source_name, post.title, post.url),
                    source=self.source_name,
                    title=post.title,
                    content=content,
                    url=post.url,
                    published_at=published_at,
                    metadata={
                        "subreddit": subreddit_name,
                        "score": post.score,
                        "num_comments": post.num_comments,
                        "upvote_ratio": post.upvote_ratio,
                        "author": str(post.author) if post.author else "unknown"
                    }
                )
                yield doc
                
        except Exception as e:
            logger.error(f"Error fetching data from Reddit r/{subreddit_name}: {e}")
