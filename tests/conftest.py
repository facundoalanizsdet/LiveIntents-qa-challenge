import pytest
import os
import requests
import json
import logging
from typing import Generator
from datetime import datetime
from services import KinesisService, RouterService

# Fixture to load configuration from environment variables
@pytest.fixture(scope="session")
def router_url() -> str:
    """Base URL of the Router service."""
    return os.getenv("ROUTER_URL", "http://localhost:9000/route")

@pytest.fixture(scope="session")
def kinesis_endpoint() -> str:
    """Kinesis Endpoint (Localstack or AWS)."""
    return os.getenv("KINESIS_URL", "http://localhost:4568")

@pytest.fixture(scope="session")
def aws_region() -> str:
    """AWS Region."""
    return os.getenv("AWS_REGION", "us-east-1")

@pytest.fixture(scope="session")
def aws_key() -> str:
    """Access Key ID."""
    return os.getenv("AWS_ACCESS_KEY_ID", "foo")

@pytest.fixture(scope="session")
def aws_secret() -> str:
    """Secret Access Key."""
    return os.getenv("AWS_SECRET_ACCESS_KEY", "bar")

# Fixture to provide the Kinesis client
@pytest.fixture(scope="module")
def kinesis_service(kinesis_endpoint, aws_region, aws_key, aws_secret) -> KinesisService:
    """Singleton instance of KinesisService for the test module."""
    return KinesisService(kinesis_endpoint, aws_region, aws_key, aws_secret)

# Fixture to provide the Router client
@pytest.fixture(scope="module")
def router_service(router_url) -> RouterService:
    """Singleton instance of RouterService for the test module."""
    return RouterService(router_url)
