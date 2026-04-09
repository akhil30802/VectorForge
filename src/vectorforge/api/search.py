from fastapi import FastAPI, HTTPException
from typing import List, Dict, Any, Optional
import uvicorn
from pydantic import BaseModel

from src.vectorforge.storage.vector_store import VectorStore
from src.vectorforge.processing.embedder import Embedder

app = FastAPI(
    title="VectorForge Search API", 
    description="Semantic Search over Financial Knowledge Base",
    version="1.0"
)

# Global instances initialized on startup
vector_store = None
embedder = None

@app.on_event("startup")
async def startup_event():
    global vector_store, embedder
    vector_store = VectorStore()
    embedder = Embedder()  # Already defaults to CPU if no GPU

class SearchQuery(BaseModel):
    query: str
    n_results: int = 5
    strategy: str = "recursive"

class SearchResult(BaseModel):
    text: str
    metadata: Dict[str, Any]
    distance: float

@app.get("/")
def read_root():
    return {"status": "VectorForge API is running!"}

@app.post("/search", response_model=List[SearchResult])
def search(request: SearchQuery):
    if not request.query.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty")
        
    try:
        # 1. Embed the search query into a vector
        query_embedding = embedder.model.encode(request.query, normalize_embeddings=True).tolist()
        
        # 2. Query the vector database
        raw_results = vector_store.semantic_search(
            strategy=request.strategy,
            query_embedding=query_embedding,
            n_results=request.n_results
        )
        
        # 3. Format the results
        formatted_results = []
        if raw_results['documents'] and len(raw_results['documents']) > 0:
            for i in range(len(raw_results['documents'][0])):
                formatted_results.append(SearchResult(
                    text=raw_results['documents'][0][i],
                    metadata=raw_results['metadatas'][0][i] or {},
                    distance=raw_results['distances'][0][i] if 'distances' in raw_results and raw_results['distances'] else 0.0
                ))
                
        return formatted_results
        
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Internal Search Error: {e}")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
