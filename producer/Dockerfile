FROM python:3.11-slim

WORKDIR /app

# Pin everything for reproducible builds.
COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt

COPY producer.py .

# Run as non-root.
USER 1000

CMD ["python", "-u", "producer.py"]
