# WARC persistent-volume ingestion API — stdlib-only Python service.
FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WARC_DATA_DIR=/data \
    WARC_HOST=0.0.0.0 \
    WARC_PORT=8080

WORKDIR /app

# The service depends only on the Python standard library.
COPY warcarchive ./warcarchive

# Persistent volume mount point; owned by the unprivileged runtime user.
RUN mkdir -p /data && chown -R nobody:nogroup /data

USER nobody

EXPOSE 8080 8000 5000

HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=5 \
    CMD python -c "import urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=5); raise SystemExit(0 if r.status == 200 else 1)"

CMD ["python", "-m", "warcarchive.server"]
