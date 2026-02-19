import time
import json
import requests
import logging
from typing import Optional, Dict, Any, Generator
from datetime import datetime

import boto3
from botocore.config import Config

# Configure basic logging for visibility
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class KinesisService:
    """
    High-level abstraction for interacting with Kinesis.
    This class encapsulates AWS SDK (Boto3) complexity so tests
    can focus on business logic rather than infrastructure.
    """
    def __init__(self, endpoint_url: str, region: str = "us-east-1", 
                 aws_key: str = "foo", aws_secret: str = "bar"):
        self.client = boto3.client(
            'kinesis',
            endpoint_url=endpoint_url,
            region_name=region,
            aws_access_key_id=aws_key,
            aws_secret_access_key=aws_secret,
            config=Config(retries={'max_attempts': 3, 'mode': 'standard'})
        )
        self._shard_iterators = {}

    def get_latest_record_by_uuid(self, stream_name: str, target_uuid: str, timeout: int = 5) -> Optional[Dict[str, Any]]:
        """
        Polls the specified stream until a record with the given UUID is found.
        
        Args:
            stream_name: Name of the Kinesis stream.
            target_uuid: The expected UUID (from X-Transaction-Id header).
            timeout: Maximum time in seconds to wait for the message.
            
        Returns:
            The message payload as a dict if found, None otherwise.
        """
        logger.info(f"Searching for UUID '{target_uuid}' in stream '{stream_name}'...")
        start_time = time.time()
        
        # Get a 'TRIM_HORIZON' (from start) or 'LATEST' (from now) iterator.
        # For deterministic tests in volatile local environments, TRIM_HORIZON is safe.
        # In production with high traffic, LATEST would be preferable but requires prior synchronization.
        shard_iterator = self._get_shard_iterator(stream_name)

        while time.time() - start_time < timeout:
            try:
                response = self.client.get_records(ShardIterator=shard_iterator, Limit=100)
                shard_iterator = response.get('NextShardIterator') # Update pointer
                
                for record in response.get('Records', []):
                    try:
                        payload = json.loads(record['Data'].decode('utf-8'))
                        if payload.get('uuid') == target_uuid:
                            logger.info(f"Record found in '{stream_name}': {payload}")
                            return payload
                    except json.JSONDecodeError:
                        logger.warning(f"Malformed record in {stream_name}")
                        continue
                
                if not shard_iterator:
                    break
                    
                time.sleep(0.5) # Avoid CPU saturation in tight loops
            except Exception as e:
                logger.error(f"Error reading from Kinesis: {e}")
                break
                
        logger.info(f"UUID '{target_uuid}' NOT found in '{stream_name}' after {timeout}s.")
        return None

    def _get_shard_iterator(self, stream_name: str) -> str:
        """Gets an iterator for the first shard of the stream."""
        # In a real scenario, we would iterate all shards. 
        # For this challenge, we assume 1 shard (typical in Localstack/Dev).
        response = self.client.describe_stream(StreamName=stream_name)
        shard_id = response['StreamDescription']['Shards'][0]['ShardId']
        
        return self.client.get_shard_iterator(
            StreamName=stream_name,
            ShardId=shard_id,
            ShardIteratorType='TRIM_HORIZON'
        )['ShardIterator']


class RouterService:
    """
    API Client for the routing service.
    Provides semantic methods to interact with the API under test.
    """
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip('/')

    def send_request(self, seed: Any) -> requests.Response:
        """Sends a GET request to the routing endpoint."""
        url = f"{self.base_url}/{seed}"
        logger.info(f"Sending GET to: {url}")
        return requests.get(url, timeout=5)
