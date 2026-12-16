FROM python:3.12-slim-bookworm AS runtime

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 OMP_NUM_THREADS=2 HF_HOME=/model-cache
WORKDIR /app

RUN pip install --index-url https://download.pytorch.org/whl/cpu 'torch==2.7.1'
COPY pyproject.toml ./
COPY src ./src
RUN pip install '.[api,vectors]' && useradd --system --create-home aas \
    && mkdir -p -m 700 /runtime /model-cache && chown aas /runtime /model-cache
COPY data/synthetic ./data/synthetic
COPY data/documents ./data/documents
COPY docker-start.sh ./
USER aas
CMD ["sh", "/app/docker-start.sh"]

FROM runtime AS test
USER root
RUN pip install '.[test]'
COPY tests ./tests
COPY mock ./mock
COPY samples ./samples
USER aas
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider"]

FROM runtime AS production
