import sqlite3
import logging
from typing import List, Optional
import os

from src.vectorforge.config import config

logger = logging.getLogger(__name__)

class MetadataStore:
    def __init__(self, db_path: str = None):
        self.db_path = db_path or config.SQLITE_DB_PATH
        
        # Ensure directory exists
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        self._init_db()

    def get_connection(self):
        return sqlite3.connect(self.db_path)

    def _init_db(self):
        with self.get_connection() as conn:
            cursor = conn.cursor()
            # Table to track ingested documents to prevent duplicates
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS main_documents (
                id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                title TEXT,
                url TEXT,
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """)
            
            # Future Phase 2 tables: chunks, pipeline_runs
            cursor.execute("""
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_type TEXT,
                status TEXT,
                started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMP
            )
            """)
            conn.commit()

    def is_document_ingested(self, doc_id: str) -> bool:
        """Check if a document has already been ingested into the system."""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM main_documents WHERE id = ?", (doc_id,))
            return cursor.fetchone() is not None

    def mark_document_ingested(self, doc_id: str, source: str, title: str, url: Optional[str]):
        """Record a document as successfully ingested."""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT OR IGNORE INTO main_documents (id, source, title, url)
                VALUES (?, ?, ?, ?)
            """, (doc_id, source, title, url))
            conn.commit()
