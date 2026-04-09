import json
import logging
import os
from pyspark.sql import SparkSession
from confluent_kafka import Consumer, KafkaException

# Fix for macOS Python fork crashes 
os.environ["OBJC_DISABLE_INITIALIZE_FORK_SAFETY"] = "YES"

from src.vectorforge.config import config
from src.vectorforge.models import Document
from src.vectorforge.processing.cleaner import TextCleaner
from src.vectorforge.processing.chunker import Chunker
from src.vectorforge.processing.embedder import Embedder
from src.vectorforge.storage.vector_store import VectorStore

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def fetch_messages_from_redpanda(batch_size=100) -> list:
    """Consumes a batch of messages from Redpanda."""
    conf = {
        'bootstrap.servers': config.REDPANDA_BROKER,
        'group.id': 'vectorforge_pyspark_group_v3',
        'auto.offset.reset': 'earliest'
    }
    
    try:
        consumer = Consumer(conf)
    except Exception as e:
        logger.error(f"Failed to connect to Redpanda: {e}")
        return []

    consumer.subscribe([config.KAFKA_TOPIC_RAW_DOCS])
    
    messages = []
    try:
        msgs = consumer.consume(num_messages=batch_size, timeout=5.0)
        for msg in msgs:
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            
            val = msg.value().decode('utf-8')
            messages.append(json.loads(val))
    finally:
        consumer.commit()
        consumer.close()
        
    return messages

def process_partition(iterator):
    """
    Spark executor nodes (runs in parallel).
    We only do Text Cleaning and Chunking here!
    PyTorch (SentenceTransformers) heavily crashes when run after Python processes
    are forked by Spark on macOS. We keep the pure Python processing distributed.
    """
    cleaner = TextCleaner()
    chunker = Chunker()
    
    all_chunks = []
    
    for doc_dict in iterator:
        try:
            doc = Document(**doc_dict)
            
            # 1. Distributed Clean
            doc.content = cleaner.clean_text(doc.content)
            if not doc.content:
                continue
                
            # 2. Distributed Chunk 
            chunks = chunker.process_document(doc)
            all_chunks.extend(chunks)
            
        except Exception as e:
            logger.error(f"Error processing document {doc_dict.get('id')}: {e}")
            
    # Return raw text chunks back to the driver
    return all_chunks

def run_batch_job():
    """Main PySpark job execution."""
    logger.info("Starting VectorForge PySpark Batch Processing Job...")
    
    docs = fetch_messages_from_redpanda(batch_size=500)
    if not docs:
        logger.info("No new documents found in Redpanda topic. Exiting.")
        return
        
    logger.info(f"Fetched {len(docs)} documents from Redpanda. Initializing PySpark to process them.")
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("VectorForge_BatchEmbedder") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "1g") \
        .getOrCreate()
        
    try:
        docs_rdd = spark.sparkContext.parallelize(docs, numSlices=4)
        
        # 1. Distributed processing (Clean & Chunk)
        logger.info("Running distributed MapReduce (Clean & Chunk)...")
        results = docs_rdd.mapPartitions(process_partition).collect()
        
        if results:
            # 2. Sequential Driver processing (Embedding & Vector DB)
            logger.info(f"Collected {len(results)} chunks. Loading PyTorch Embedding Model on Driver...")
            embedder = Embedder()
            embedded_chunks = embedder.generate_embeddings(results)
            
            logger.info("Writing processed chunks to ChromaDB...")
            vector_store = VectorStore()
            vector_store.upsert_chunks(embedded_chunks)
        
            logger.info(f"SUCCESS: PySpark job completed. {len(results)} total chunks successfully processed and embedded into ChromaDB.")
        
    except Exception as e:
        logger.error(f"PySpark job failed: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    run_batch_job()
