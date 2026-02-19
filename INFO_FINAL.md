# QA Challenge Execution Report - Professional Level

## 1. Introduction
This document details the strategy, architecture, and validation implemented for the LiveIntent QA Challenge. The goal was to design a robust, maintainable, and scalable test suite that simulates a professional Quality Engineering environment.

## 2. Testing Strategy
A **Component/Integration Testing** approach was adopted. We are not testing isolated units of Scala code, but rather the behavior of the deployed `Router` microservice in a containerized environment, interacting with a real (emulated) Kinesis infrastructure.

### Testing Scope
*   **Core Functionality (Happy Path):** Verification of routing based on parity (Odd/Even).
*   **Data Integrity:** Validation that the payload in Kinesis exactly matches the input and response metadata (UUID).
*   **Negative Cases:** Confirmation that messages are **not** duplicated in the incorrect stream.
*   **Input Validation:** Handling of non-numeric inputs and edge cases (0, negative numbers, MAX_INT).

## 3. Technology Stack

| Tool | Justification |
| :--- | :--- |
| **Python 3.13** | De facto standard language in automation due to its readability and rich ecosystem of libraries. |
| **Pytest** | Modern testing framework, preferred over `unittest` for its concise syntax, powerful *fixture* system, and detailed reporting. |
| **Boto3** | Official AWS SDK for Python. Allows native interaction with Kinesis (and Localstack), facilitating the transition to real cloud environments. |
| **Requests** | Human-friendly and robust HTTP client for interacting with the REST API. |
| **Docker & Docker Compose** | Orchestration of the test environment to ensure parity between development and CI/CD. |

## 4. Solution Architecture (`tests/`)

The initial monolithic solution was refactored into a modular architecture based on **Separation of Concerns**:

```
qa-challenge-master/
├── tests/
│   ├── conftest.py       # Global configuration and Fixtures (Dependency Injection)
│   ├── services.py       # Service Object Pattern (API and Kinesis Abstraction)
│   ├── test_routing.py   # Declarative definition of test cases
│   └── __init__.py
├── requirements.txt      # Exact dependencies for reproducibility
└── README.md             # Original instructions
```

### Key Design Decisions
1.  **Service Object Pattern (`services.py`):**
    *   **Why:** Tests should not know the implementation details of how to read from Kinesis (iterators, shards, polling).
    *   **Implementation:** The `KinesisService` class encapsulates the polling and shard handling logic. If the Kinesis implementation changes (e.g., multiple shards), only this file is updated, not the tests.
    
2.  **Pytest Fixtures (`conftest.py`):**
    *   **Why:** To manage the lifecycle of resources (Boto3 clients, HTTP sessions) and configuration.
    *   **Benefit:** Allows injecting pre-configured clients into tests, keeping tests clean and focused on business logic.

3.  **Configurability (Environment Variables):**
    *   **Requirement:** "configurable scenarios, e.g. we'd like to test this service on an actual environment".
    *   **Solution:** Services read configuration from environment variables (`ROUTER_URL`, `KINESIS_URL`, `AWS_REGION`), with safe defaults for local. This allows running the same suite against Staging/Prod without code changes.

4.  **Wait Strategy (Polling):**
    *   **Challenge:** Kinesis is asynchronous; the message does not appear immediately after the POST.
    *   **Solution:** A smart *polling* mechanism with `timeout` and `backoff` was implemented in `KinesisService.get_latest_record_by_uuid`. We use `TRIM_HORIZON` to ensure complete reading in ephemeral test environments.

## 5. Execution Instructions

### Prerequisites
*   Docker and Docker Compose installed and running.
*   Python 3.10+ installed.

### Steps
1.  **Start Infrastructure:**
    ```bash
    docker-compose up -d
    ```
    *Note: Wait a few seconds for Localstack to initialize Kinesis.*

2.  **Prepare Python Environment:**
    ```bash
    python -m venv venv
    .\venv\Scripts\activate  # On Windows
    # source venv/bin/activate  # On Linux/Mac
    pip install -r requirements.txt
    ```

3.  **Run Tests:**
    ```bash
    python -m pytest tests/ -v
    ```

## 6. Expected Results
Successful execution will show:
```
tests/test_routing.py::TestRouterService::test_odd_seeds[13-li-stream-odd] PASSED
tests/test_routing.py::TestRouterService::test_odd_seeds[99-li-stream-odd] PASSED
...
tests/test_routing.py::TestRouterService::test_invalid_input_bad_request PASSED
```
This confirms that the Router service meets all specified functional and robustness requirements.
