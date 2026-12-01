# ---------------------------------------------------------------------------
# DataTrust application image.
#
# Multi-stage so the dashboard's heavier dependencies (Streamlit, Plotly) are
# not carried by the ingestion worker, which is the container that runs
# continuously.
# ---------------------------------------------------------------------------

FROM python:3.12-slim-bookworm AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# librdkafka is the C library confluent-kafka binds to. The wheel bundles it,
# but ca-certificates and a libpq runtime are still needed for TLS and psycopg.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        libpq5 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependency layer first so application edits do not invalidate the install.
COPY pyproject.toml README.md ./
COPY src/ ./src/
RUN pip install --no-cache-dir .

# Run as a non-root user. The warehouse volume is the only writable path the
# worker needs.
RUN useradd --create-home --uid 10001 datatrust \
    && mkdir -p /var/lib/datatrust/warehouse \
    && chown -R datatrust:datatrust /var/lib/datatrust /app
USER datatrust

COPY --chown=datatrust:datatrust sql/ ./sql/
COPY --chown=datatrust:datatrust configs/ ./configs/

# Fail fast if the package did not actually install.
RUN python -c "import datatrust; print(datatrust.__version__)"

CMD ["datatrust", "--help"]


# --- dashboard ------------------------------------------------------------
FROM base AS dashboard

USER root
RUN pip install --no-cache-dir "streamlit>=1.39,<2" "plotly>=5.24,<6"
USER datatrust

COPY --chown=datatrust:datatrust dashboard/ ./dashboard/

EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0"]
