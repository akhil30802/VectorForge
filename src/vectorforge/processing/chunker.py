from typing import List, Dict, Any
from src.vectorforge.models import Document
from langchain_text_splitters import RecursiveCharacterTextSplitter

class Chunker:
    def __init__(self, chunk_size: int = 500, chunk_overlap: int = 50):
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap
        self.recursive_splitter = RecursiveCharacterTextSplitter(
            chunk_size=self.chunk_size,
            chunk_overlap=self.chunk_overlap,
            separators=["\n\n", "\n", ".", " "]
        )

    def chunk_fixed(self, text: str) -> List[str]:
        """Baseline fixed-size chunking"""
        chunks = []
        for i in range(0, len(text), self.chunk_size - self.chunk_overlap):
            chunks.append(text[i:i + self.chunk_size])
        return chunks

    def chunk_recursive(self, text: str) -> List[str]:
        """LangChain recursive character text splitter."""
        docs = self.recursive_splitter.create_documents([text])
        return [doc.page_content for doc in docs]

    def process_document(self, doc: Document) -> List[Dict[str, Any]]:
        """
        Takes a document and generates chunks using multiple strategies.
        Returns a list of dictionaries ready to be embedded.
        """
        # For demonstration purposes, we will use Recursive as our primary
        # but you can easily loop through all 3 strategies and tag them
        # in the metadata if you want to store all 3 in the Vector DB for comparison.
        
        all_chunks = []
        
        # 1. Fixed Chucking (Baseline)
        fixed_chunks_text = self.chunk_fixed(doc.content)
        for i, chunk_text in enumerate(fixed_chunks_text):
            all_chunks.append({
                "doc_id": doc.id,
                "strategy": "fixed",
                "chunk_index": i,
                "text": chunk_text,
                "metadata": {
                    "source": doc.source,
                    "ticker": doc.ticker_symbols[0] if doc.ticker_symbols else "UNKNOWN",
                    "strategy": "fixed"
                }
            })
            
        # 2. Recursive Chunking (Best general purpose)
        recursive_chunks_text = self.chunk_recursive(doc.content)
        for i, chunk_text in enumerate(recursive_chunks_text):
            all_chunks.append({
                "doc_id": doc.id,
                "strategy": "recursive",
                "chunk_index": i,
                "text": chunk_text,
                "metadata": {
                    "source": doc.source,
                    "ticker": doc.ticker_symbols[0] if doc.ticker_symbols else "UNKNOWN",
                    "strategy": "recursive"
                }
            })
            
        return all_chunks
