import pytest
import requests
import json
import uuid
import logging
from typing import Generator
from services import KinesisService, RouterService

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TestRouterService:
    """
    Functional tests for the Router service.
    Validates routing behavior based on seed parity.
    """

    @pytest.mark.parametrize("seed, expected_stream", [
        (13, "li-stream-odd"),
        (99, "li-stream-odd"),
        (1, "li-stream-odd")
    ])
    def test_odd_seeds(self, kinesis_service, router_service, seed, expected_stream):
        """
        Validates that an odd seed sends a message to li-stream-odd and NOT to li-stream-even.
        """
        logger.info(f"Testing Odd Seed: {seed}")
        response = router_service.send_request(seed)
        
        # Validate HTTP Response
        assert response.status_code == 200
        tx_id = response.headers.get("X-Transaction-Id")
        assert tx_id is not None, "Header X-Transaction-Id missing"

        # Validate Presence in Correct Stream
        record = kinesis_service.get_latest_record_by_uuid(expected_stream, tx_id)
        assert record is not None, f"Message not found in {expected_stream}"
        assert record['seed'] == seed, "Incorrect 'seed' payload in Kinesis"

        # Validate Absence in Incorrect Stream
        wrong_stream = "li-stream-even"
        record_wrong = kinesis_service.get_latest_record_by_uuid(wrong_stream, tx_id, timeout=2)
        assert record_wrong is None, f"Error: Message incorrectly found in {wrong_stream}"

    @pytest.mark.parametrize("seed, expected_stream", [
        (42, "li-stream-even"),
        (0, "li-stream-even"),
        (100, "li-stream-even")
    ])
    def test_even_seeds(self, kinesis_service, router_service, seed, expected_stream):
        """
        Validates that an even seed (including 0) sends a message to li-stream-even and NOT to li-stream-odd.
        """
        logger.info(f"Testing Even Seed: {seed}")
        response = router_service.send_request(seed)
        
        # Validate HTTP Response
        assert response.status_code == 200
        tx_id = response.headers.get("X-Transaction-Id")
        assert tx_id is not None

        # Validate Presence in Correct Stream
        record = kinesis_service.get_latest_record_by_uuid(expected_stream, tx_id)
        assert record is not None
        assert record['seed'] == seed

        # Validate Absence in Incorrect Stream
        wrong_stream = "li-stream-odd"
        record_wrong = kinesis_service.get_latest_record_by_uuid(wrong_stream, tx_id, timeout=2)
        assert record_wrong is None, f"Error: Message incorrectly found in {wrong_stream}"

    def test_negative_seeds(self, kinesis_service, router_service):
        """
        Validates that negative seeds follow the same parity logic.
        """
        # Negative Odd
        seed_odd = -7
        response = router_service.send_request(seed_odd)
        tx_id_odd = response.headers.get("X-Transaction-Id")
        record_odd = kinesis_service.get_latest_record_by_uuid("li-stream-odd", tx_id_odd)
        assert record_odd['seed'] == seed_odd

        # Negative Even
        seed_even = -2
        response = router_service.send_request(seed_even)
        tx_id_even = response.headers.get("X-Transaction-Id")
        record_even = kinesis_service.get_latest_record_by_uuid("li-stream-even", tx_id_even)
        assert record_even['seed'] == seed_even

    def test_large_numbers(self, kinesis_service, router_service):
        """
        Validates handling of large integers (64-bit).
        """
        seed = 9223372036854775807 # Max 64-bit int (odd)
        response = router_service.send_request(seed)
        
        # If service fails (500) or truncates, this test will fail.
        assert response.status_code == 200, "Service failed with large number."
        tx_id = response.headers.get("X-Transaction-Id")
        
        record = kinesis_service.get_latest_record_by_uuid("li-stream-odd", tx_id)
        assert record is not None
        assert record['seed'] == seed

    def test_invalid_input_bad_request(self, router_service):
        """
        Validates that non-numeric inputs return 400 Bad Request.
        """
        invalid_seeds = ["abc", "12.5", "undefined", "NaN"]
        for seed in invalid_seeds:
            logger.info(f"Testing Invalid Seed: {seed}")
            response = router_service.send_request(seed)
            assert response.status_code == 400, f"Expected 400 for '{seed}', received {response.status_code}"
