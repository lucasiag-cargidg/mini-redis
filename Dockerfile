FROM python:3.12-slim
WORKDIR /app
COPY src/ src/
ENV PYTHONPATH=/app/src
VOLUME ["/data"]
EXPOSE 6379
# AOF + snapshot live in /data so data survives container restarts.
CMD ["python3", "-m", "mini_redis", "--host", "0.0.0.0", "--port", "6379", \
     "--appendonly", "yes", "--appendfilename", "/data/appendonly.aof", \
     "--snapshot", "/data/dump.snapshot"]
