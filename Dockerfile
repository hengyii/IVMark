FROM python:3.10-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jdk-headless maven git && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY . /workspace

RUN python -m pip install --no-cache-dir "setuptools>=64" "wheel" "pytest>=7" "duckdb>=1" "sqlglot>=30,<31"
RUN python -m pip install --no-cache-dir --no-build-isolation --no-deps -e .
RUN mvn -f generator/pom.xml -DskipTests package

CMD ["sh", "-c", "python paper/analysis/reproduce_paper_tables.py && pytest tests/test_paper_metrics.py tests/test_clock_data_ablation.py -v"]
