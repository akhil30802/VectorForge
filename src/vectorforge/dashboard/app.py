import streamlit as st
import requests
import json

st.set_page_config(page_title="VectorForge Analytics", page_icon="📈", layout="wide")

st.title("🛡️ VectorForge: AI Finance Knowledge Engine")
st.markdown("Query the financial knowledge graph processed via PySpark and stored in ChromaDB.")

# Sidebar Settings
st.sidebar.header("Search Configuration")
search_strategy = st.sidebar.selectbox(
    "Chunking Strategy",
    ("recursive", "fixed"),
    help="Recursive is paragraph-aware. Fixed is character-length based."
)

n_results = st.sidebar.slider("Number of results", min_value=1, max_value=10, value=3)

# Search Input
query = st.text_input("Enter your financial research query:", placeholder="e.g. How are tech stocks performing today?")

if st.button("Search Intelligence Base"):
    if not query:
        st.warning("Please enter a query first.")
    else:
        with st.spinner('Querying VectorForge API...'):
            try:
                # Call our FastAPI backend
                response = requests.post(
                    "http://127.0.0.1:8000/search",
                    json={
                        "query": query,
                        "n_results": n_results,
                        "strategy": search_strategy
                    }
                )
                
                if response.status_code == 200:
                    results = response.json()
                    st.success(f"Found {len(results)} highly contextual matches!")
                    
                    for i, res in enumerate(results):
                        with st.expander(f"Result {i+1} (Source: {res['metadata'].get('source', 'unknown')} | Distance: {res['distance']:.3f})"):
                            
                            ticker = res['metadata'].get('ticker', 'UNKNOWN')
                            if ticker != 'UNKNOWN':
                                st.markdown(f"**Associated Ticker:** `{ticker}`")
                                
                            st.markdown(f"> {res['text']}")
                else:
                    st.error(f"API Error: {response.status_code} - {response.text}")
                    
            except requests.exceptions.ConnectionError:
                st.error("Failed to connect to the API. Is your FastAPI server (`make api`) running on port 8000?")
