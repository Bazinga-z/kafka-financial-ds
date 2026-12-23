FROM docker.arvancloud.ir/library/python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt -i https://mirror-pypi.runflare.com/simple

COPY app.py .
CMD ["python", "-u", "app.py"]
