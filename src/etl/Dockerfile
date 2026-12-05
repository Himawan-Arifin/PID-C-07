FROM python:3.11-slim

WORKDIR /app

COPY requirements-sink.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY mongo_sink.py .

CMD ["python", "-u", "mongo_sink.py"]
