import logging
import json
import argparse
from typing import List
from confluent_kafka import Producer

from src.vectorforge.config import config
from src.vectorforge.models import Document
from src.vectorforge.storage.metadata_store import MetadataStore

# Import collectors
from src.vectorforge.ingestion.base import BaseDataCollector
from src.vectorforge.ingestion.finnhub import FinnhubCollector
from src.vectorforge.ingestion.alpha_vantage import AlphaVantageCollector
from src.vectorforge.ingestion.local_files import LocalFileCollector
from src.vectorforge.ingestion.reddit import RedditCollector

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result."""
    if err is not None:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')

def get_active_collectors() -> List[BaseDataCollector]:
    """Instantiate all configured collectors."""
    collectors = []
    
    # Always available
    collectors.append(LocalFileCollector())
    
    if config.FINNHUB_API_KEY and config.FINNHUB_API_KEY != "your_finnhub_api_key_here":
        collectors.append(FinnhubCollector())
    else:
        logger.warning("Finnhub disabled: missing API key.")
        
    if config.ALPHA_VANTAGE_API_KEY and config.ALPHA_VANTAGE_API_KEY != "your_alpha_vantage_api_key_here":
        collectors.append(AlphaVantageCollector())
    else:
        logger.warning("Alpha Vantage disabled: missing API key.")
        
    if config.REDDIT_CLIENT_ID and config.REDDIT_CLIENT_ID != "your_reddit_client_id_here":
        collectors.append(RedditCollector())
    else:
        logger.warning("Reddit disabled: missing Client ID.")
        
    return collectors

def run_ingestion(source_filter: str = None):
    """Run ingestion for all or specified sources."""
    metadata_store = MetadataStore()
    
    # Initialize Redpanda producer
    producer_config = {'bootstrap.servers': config.REDPANDA_BROKER}
    try:
        producer = Producer(producer_config)
    except Exception as e:
        logger.error(f"Failed to connect to Redpanda broker at {config.REDPANDA_BROKER}: {e}")
        logger.error("Ensure 'docker compose up -d' is running.")
        return

    collectors = get_active_collectors()
    if source_filter:
        collectors = [c for c in collectors if c.source_name == source_filter]

    total_ingested = 0
    total_skipped = 0

    for collector in collectors:
        logger.info(f"Starting ingestion from {collector.source_name}...")
        
        try:
            # Different collectors might need different args; for this simple runner, we use default fetch_data
            for doc in collector.fetch_data():
                
                if metadata_store.is_document_ingested(doc.id):
                    total_skipped += 1
                    continue
                
                # Convert Pydantic core model to JSON via string
                doc_json = doc.model_dump_json()
                
                # Produce to Redpanda
                try:
                    producer.produce(
                        topic=config.KAFKA_TOPIC_RAW_DOCS,
                        key=doc.id.encode('utf-8'),
                        value=doc_json.encode('utf-8'),
                        callback=delivery_report
                    )
                    # Poll occasionally to handle callbacks
                    producer.poll(0)
                    
                    # Mark in SQLite
                    metadata_store.mark_document_ingested(doc.id, doc.source, doc.title, doc.url)
                    total_ingested += 1
                    
                except BufferError:
                    logger.warning("Local producer queue full, waiting for deliveries...")
                    producer.poll(1)
                    # Retry produce logic could go here
                
        except Exception as e:
            logger.error(f"Error executing collector {collector.source_name}: {e}")

    # Wait for any outstanding messages to be delivered and delivery report callbacks to be triggered
    logger.info("Flushing producer buffer...")
    producer.flush()
    
    logger.info(f"Ingestion completed. Total newly ingested: {total_ingested}. Skipped (already ingested): {total_skipped}.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run VectorForge Ingestion Pipeline")
    parser.add_argument("--source", type=str, help="Run a specific source only (e.g., finnhub, alpha_vantage, local_files, reddit)", default=None)
    args = parser.parse_args()
    
    run_ingestion(source_filter=args.source)
