# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Context

This is MSDS 432 (Data Engineering) Final Project: **Real-Time Retail Flash Sale Analytics**. The goal is to build a data engineering solution that processes and analyzes real-time retail flash sale data.

**Key Project Documentation:**
- `Project 1- Real-Time Retail Flash Sale Analytics.pdf` — Contains project specifications and requirements
- `EI_States_V6.docx` — Additional project reference material

## Project Structure (Once Initialized)

When code is added to this project, use this recommended structure:

```
.
├── src/                    # Source code
│   ├── ingest/            # Data ingestion pipeline (APIs, file readers)
│   ├── transform/         # Data transformation and processing
│   ├── load/              # Data loading to warehouses/storage
│   ├── analytics/         # Analytics queries and models
│   └── utils/             # Shared utilities
├── tests/                 # Test suites
├── config/                # Configuration files (dev, staging, prod)
├── scripts/               # Utility scripts (setup, migrations, etc.)
├── docs/                  # Additional documentation
├── requirements.txt       # Python dependencies
├── Makefile               # Common build/test commands
└── README.md              # Project overview and setup instructions
```

## Common Development Commands

These commands will be typical for this data engineering project:

### Python Setup
```bash
# Create virtual environment
python -m venv venv
source venv/Scripts/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
pip install -r requirements-dev.txt  # dev/testing dependencies
```

### Running & Testing
```bash
# Run unit tests
pytest tests/

# Run specific test file
pytest tests/test_ingest.py

# Run with coverage
pytest --cov=src tests/

# Run linting
flake8 src/ tests/
black --check src/ tests/
isort --check-only src/ tests/
```

### Code Quality
```bash
# Format code
black src/ tests/
isort src/ tests/

# Type checking (if using mypy)
mypy src/
```

### Data Pipeline Execution
```bash
# Run full ETL pipeline
python -m src.pipeline

# Run specific stage
python -m src.ingest.main
python -m src.transform.main
python -m src.load.main

# Run with debug logging
DEBUG=true python -m src.pipeline
```

## Technology Recommendations for Data Engineering

Given the real-time flash sale analytics requirement, consider:

- **Data Ingestion:** Kafka/Kinesis (for streaming) or REST APIs (for batching)
- **Processing:** PySpark (batch) or Flink (streaming)
- **Storage:** Data Warehouse (Snowflake/BigQuery) or Data Lake (S3 + Parquet)
- **Analytics:** SQL for aggregations; pandas/Polars for transformations
- **Orchestration:** Airflow or Prefect for scheduling pipelines
- **Monitoring:** Prometheus/Grafana or cloud-native monitoring

## Development Guidelines

1. **Code Organization:** Keep ingest/transform/load as separate modules with clear interfaces
2. **Testing:** Write tests for each pipeline stage; use fixtures for test data
3. **Configuration:** Use environment variables or config files (e.g., YAML) for deployment settings
4. **Logging:** Use Python's logging module consistently; enable DEBUG for troubleshooting
5. **Git Workflow:** Main branch for production-ready code; feature branches for development
6. **Documentation:** Add docstrings for functions, especially transformation logic

## Next Steps

1. Initialize a Python project structure with `setup.py` or `pyproject.toml`
2. Create a `README.md` with project overview, requirements, and quick-start guide
3. Set up CI/CD pipeline (GitHub Actions, GitLab CI, or similar)
4. Define data schemas and validation rules early
5. Establish monitoring/alerting for the real-time pipeline

## Notes for Future Sessions

- This is an academic course project; requirements are in the PDF documentation
- Real-time means latency is likely critical—benchmark end-to-end pipeline latency
- Test with realistic data volumes; toy datasets won't catch scalability issues
- Document any assumptions made about data freshness, accuracy, or availability
