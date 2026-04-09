import os
import glob
from typing import Iterator
from datetime import datetime
import logging

from src.vectorforge.models import Document
from src.vectorforge.ingestion.base import BaseDataCollector

logger = logging.getLogger(__name__)

class LocalFileCollector(BaseDataCollector):
    def __init__(self, data_dir: str = "data/sample_docs"):
        self.data_dir = data_dir
        if not os.path.exists(self.data_dir):
            os.makedirs(self.data_dir, exist_ok=True)

    @property
    def source_name(self) -> str:
        return "local_files"

    def fetch_data(self) -> Iterator[Document]:
        """
        Reads local text and markdown files from the data directory.
        Future support: PDFs (requires PyPDF2).
        """
        search_pattern = os.path.join(self.data_dir, "**/*.*")
        for filepath in glob.glob(search_pattern, recursive=True):
            if not os.path.isfile(filepath):
                continue
                
            ext = os.path.splitext(filepath)[1].lower()
            
            # Currently supporting text-based files. 
            if ext in ['.txt', '.md', '.csv']:
                try:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        content = f.read()
                        
                    filename = os.path.basename(filepath)
                    stat = os.stat(filepath)
                    published_at = datetime.fromtimestamp(stat.st_ctime)
                    
                    doc = Document(
                        id=Document.generate_id(self.source_name, filename, filepath),
                        source=self.source_name,
                        title=filename,
                        content=content,
                        url=f"file://{os.path.abspath(filepath)}",
                        published_at=published_at,
                        metadata={
                            "file_extension": ext,
                            "file_size_bytes": stat.st_size
                        }
                    )
                    yield doc
                except Exception as e:
                    logger.error(f"Error reading file {filepath}: {e}")
            elif ext == '.pdf':
                logger.warning(f"PDF support pending for {filepath}. Please install PyPDF2.")
