# One image for the router, the hive pods and the visitor load generator.
# Build from the repository root (the ring comes from the original load balancer):
#   docker build -f agenthive/Dockerfile -t agenthive:latest .
FROM python:3.12-slim

WORKDIR /app
COPY agenthive/requirements.txt agenthive/requirements.txt
RUN pip install --no-cache-dir -r agenthive/requirements.txt

COPY lb/__init__.py lb/hash_ring.py lb/
COPY agenthive/ agenthive/

RUN useradd --uid 10001 --no-create-home hive
USER 10001
ENV PYTHONUNBUFFERED=1
EXPOSE 8000 8080

# Override with `python -m agenthive.hive` for pods, `python -m agenthive.visitors` for load.
CMD ["python", "-m", "agenthive.router"]
