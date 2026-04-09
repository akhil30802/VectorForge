import chromadb
from typing import List, Dict, Any
import logging
from src.vectorforge.config import config

logger = logging.getLogger(__name__)

class VectorStore:
    def __init__(self, db_path: str = None):
        self.db_path = db_path or config.CHROMA_DB_PATH
        # Initialize an in-process persistent ChromaDB instance
        self.client = chromadb.PersistentClient(path=self.db_path)
        
        # We will keep collections per chunking strategy
        self.collections = {
            "fixed": self.client.get_or_create_collection(name="finance_fixed"),
            "recursive": self.client.get_or_create_collection(name="finance_recursive")
        }

    def upsert_chunks(self, chunks: List[Dict[str, Any]]):
        """
        Upserts a batch of chunks into the appropriate vector collections.
        """
        if not chunks:
            return

        # Organize chunks by strategy
        strategy_buckets = {"fixed": [], "recursive": []}
        for chunk in chunks:
            strat = chunk.get("strategy")
            if strat in strategy_buckets:
                strategy_buckets[strat].append(chunk)

        for strat, bucket in strategy_buckets.items():
            if not bucket:
                continue
                
            collection = self.collections[strat]
            
            ids = [f"{c['doc_id']}_{c['chunk_index']}" for c in bucket]
            embeddings = [c["embedding"] for c in bucket]
            metadatas = [c["metadata"] for c in bucket]
            documents = [c["text"] for c in bucket]

            try:
                collection.upsert(
                    ids=ids,
                    embeddings=embeddings,
                    metadatas=metadatas,
                    documents=documents
                )
                logger.info(f"Upserted {len(bucket)} chunks to the '{strat}' collection.")
            except Exception as e:
                logger.error(f"Error upserting to ChromaDB collection {strat}: {e}")

    def semantic_search(self, strategy: str, query_embedding: List[float], n_results: int = 5) -> Dict[str, Any]:
        """
        Searches the vector database for the closest semantic matches.
        """
        if strategy not in self.collections:
            raise ValueError(f"Unknown strategy: {strategy}")
            
        collection = self.collections[strategy]
        
        results = collection.query(
            query_embeddings=[query_embedding],
            n_results=n_results
        )
        return results
