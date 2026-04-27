FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/climasus_readdbc_py

COPY docker/benchmark-readers/requirements.txt /tmp/benchmark-requirements.txt
RUN python -m pip install --upgrade pip setuptools wheel \
    && python -m pip install -r /tmp/benchmark-requirements.txt

COPY pyproject.toml setup.py README.md ./
COPY src ./src
COPY tests ./tests
COPY scripts ./scripts
COPY notebooks ./notebooks
COPY docs ./docs

RUN python -m pip install -e ".[dev]" \
    && python -c "from climasus_readdbc._blast import BACKEND; assert BACKEND == 'native', BACKEND"

ENV BENCH_SCRIPT=/opt/climasus_readdbc_py/scripts/bench_readers_matrix.py

RUN mkdir -p /workspace
WORKDIR /workspace

EXPOSE 8888

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", "--NotebookApp.token="]
