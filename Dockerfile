FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app \
    TZ=Asia/Jakarta

WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
RUN python -m pip install --upgrade pip && \
    python -m pip install -r requirements.txt -r requirements-dev.txt

COPY app/ /app/
COPY tests/ /app/tests/
COPY tools/ /app/tools/
COPY pytest.ini /app/pytest.ini

# Runtime state is mounted at /data and is never baked into the image.
WORKDIR /data
EXPOSE 8050

HEALTHCHECK --interval=30s --timeout=5s --start-period=180s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8050/healthz',timeout=4).status==200 else 1)"

CMD ["sh", "-c", "exec python /app/swing_cockpit.py --host 0.0.0.0 --port 8050 --account ${ACCOUNT:-10000} --risk ${RISK:-1} --max-pos ${MAX_POS:-25} --stop ${STOP_MODE:-structural} --slippage-bps ${PAPER_SLIPPAGE_BPS:-5} --commission-per-share ${PAPER_COMMISSION_PER_SHARE:-0.005} --min-commission ${PAPER_MIN_COMMISSION:-1} --quote-delay-min ${LIVE_QUOTE_DELAY_MINUTES:-15} --quote-stale-min ${QUOTE_STALE_AFTER_MINUTES:-30} ${WEBHOOK_URL:+--webhook $WEBHOOK_URL --webhook-min ${WEBHOOK_MIN:-HIGH}}"]
