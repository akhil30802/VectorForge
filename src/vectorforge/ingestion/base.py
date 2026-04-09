from abc import ABC, abstractmethod
from typing import Iterator, List
from src.vectorforge.models import Document

class BaseDataCollector(ABC):
    """
    Abstract base class for all data ingestion collectors.
    """
    
    @property
    @abstractmethod
    def source_name(self) -> str:
        """Name of the data source (e.g., 'finnhub', 'reddit')."""
        pass

    @abstractmethod
    def fetch_data(self, **kwargs) -> Iterator[Document]:
        """
        Fetches data from the source and yields Document objects.
        Should handle pagination and API limits internally.
        """
        pass
