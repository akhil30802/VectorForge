import json
import logging
import os
from pyspark.sql import SparkSession
from confluent_kafka import Consumer, KafkaException

from src.vectorforge.config import config
from src.vectorforge.models import Document
from src.vectorforge.processing.cleaner import TextCleaner
from src.vectorforge.processing.chunker import Chunker
from src.vectorforge.processing.embedder import Embedder
from src.vectorforge.storage.vector_store import VectorStore

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def fetch_messages_from_redpanda(batch_size=100) -> list:
    """
    Consumes a batch of messages from Redpanda. 
    In a fully distributed environment, Spark would read Kafka directly, 
    but for this 8GB M1-optimized architecture, we fetch a micro-batch 
    and then distribute the heavy computation (chunking/embedding) via Spark.
    """
    conf = {
        'bootstrap.servers': config.REDPANDA_BROKER,
        'group.id': 'vectorforge_pyspark_group',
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
    This function runs on the Spark executor nodes.
    It takes a partition of documents, cleans them, chunks them, 
    generates embeddings, and writes to ChromaDB.
    """
    # Initialize heavy objects once per partition (in executor)
    cleaner = TextCleaner()
    chunker = Chunker()
    embedder = Embedder()
    vector_store = VectorStore()
    
    all_chunks = []
    
    for doc_dict in iterator:
        try:
            # Reconstruct Pydantic model
            doc = Document(**doc_dict)
            
            # 1. Clean
            doc.content = cleaner.clean_text(doc.content)
            if not doc.content:
                continue
                
            # 2. Chunk (creates multiple chunk dictionaries)
            chunks = chunker.process_document(doc)
            
            # 3. Embed
            embedded_chunks = embedder.generate_embeddings(chunks)
            
            # Extend our partition chunk list
            all_chunks.extend(embedded_chunks)
            
        except Exception as e:
            logger.error(f"Error processing document {doc_dict.get('id')}: {e}")
            
    # 4. Write to Vector DB (in batches for efficiency)
    if all_chunks:
        vector_store.upsert_chunks(all_chunks)
        
    return [len(all_chunks)] # Return sum of processed chunks for this partition

def run_batch_job():
    """Main PySpark job execution."""
    logger.info("Starting VectorForge PySpark Batch Processing Job...")
    
    # 1. Fetch data from Redpanda
    docs = fetch_messages_from_redpanda(batch_size=500)
    if not docs:
        logger.info("No new documents found in Redpanda topic. Exiting.")
        return
        
    logger.info(f"Fetched {len(docs)} documents from Redpanda. Initializing PySpark to process them.")
    
    # 2. Initialize Spark
    spark = SparkSession.builder \
        .appName("VectorForge_BatchEmbedder") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "1g") \
        .getOrCreate()
        
    try:
        # 3. Parallelize documents into RDD
        # Using 4 partitions to leverage multi-core processing
        docs_rdd = spark.sparkContext.parallelize(docs, numSlices=4)
        
        # 4. Process partitions in parallel (Clean -> Chunk -> Embed -> Save)
        results = docs_rdd.mapPartitions(process_partition).collect()
        
        total_chunks_saved = sum(results)
        logger.info(f"SUCCESS: PySpark job completed. {total_chunks_saved} total chunks successfully processed and embedded into ChromaDB.")
        
    except Exception as e:
        logger.error(f"PySpark job failed: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    run_batch_job()
