from typing import List, Dict, Any
from sentence_transformers import SentenceTransformer
import logging

logger = logging.getLogger(__name__)

class Embedder:
    def __init__(self, model_name: str = "all-MiniLM-L6-v2"):
        """
        Initialize the embedding model.
        all-MiniLM-L6-v2 is small (~80MB), fast, and fine-tuned for sentence similarity.
        Dimensions: 384
        """
        logger.info(f"Loading embedding model: {model_name}")
        self.model = SentenceTransformer(model_name)

    def generate_embeddings(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Takes a list of chunk dictionaries, generates vector embeddings, 
        and adds them to the dictionaries.
        """
        if not chunks:
            return []

        texts = [chunk["text"] for chunk in chunks]
        
        # Batch encode
        embeddings = self.model.encode(texts, normalize_embeddings=True)
        
        for i, chunk in enumerate(chunks):
            # Convert numpy array to list for JSON/ChromaDB serialization
            chunk["embedding"] = embeddings[i].tolist()
            
        return chunks
