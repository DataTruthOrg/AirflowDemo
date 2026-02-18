FROM apache/airflow:2.8.1-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Install uv package manager as root
RUN curl -LsSf https://astral.sh/uv/install.sh | sh && \
    mv /root/.local/bin/uv /usr/local/bin/uv && \
    mv /root/.local/bin/uvx /usr/local/bin/uvx

# Copy project dependency files from docker/airflow directory
COPY docker/airflow/pyproject.toml docker/airflow/uv.lock /tmp/

WORKDIR /tmp

# Install dependencies with uv (system-wide as root)
RUN uv pip install --system --no-cache .

# Create dbt directory and set permissions for airflow user
RUN mkdir -p /opt/dbt/vegetable_analytics && \
    chown -R airflow:root /opt/dbt

USER airflow

# Update typing-extensions for the airflow user to fix dbt compatibility
RUN pip install --no-cache-dir --upgrade "typing-extensions>=4.9.0"

WORKDIR /opt/airflow

ENV PATH="/home/airflow/.local/bin:${PATH}"
