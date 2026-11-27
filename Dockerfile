FROM python:3.11-slim-bookworm
WORKDIR /work
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY stream.py .
COPY data ./data
CMD ["python", "stream.py", "--help"]
