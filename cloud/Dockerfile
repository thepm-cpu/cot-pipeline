# One image runs both the Telegram bot and the pipeline jobs.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Africa/Lagos \
    COTPIPE_DATA_DIR=/data

# Run as a normal user, never as root. UID 10001 owns /opt/cotpipe/data on the server.
RUN useradd --create-home --uid 10001 --user-group app \
    && install -d -o app -g app /data

WORKDIR /app

COPY requirements.txt /tmp/requirements-ops.txt
COPY pipeline/requirements.txt /tmp/requirements-pipeline.txt
RUN pip install --no-cache-dir -r /tmp/requirements-ops.txt -r /tmp/requirements-pipeline.txt

COPY ops/ ops/
COPY pipeline/ pipeline/
# Host files (compose.yaml, systemd units, scripts). The deploy script copies them out of the image.
COPY deploy/ deploy/

ARG VERSION=dev
ENV COTPIPE_VERSION=${VERSION}

USER 10001:10001
ENTRYPOINT ["python", "-m"]
CMD ["ops.bot"]
