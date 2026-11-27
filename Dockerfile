# Condense Custom Transform image (Applications -> Build Application uses this file).
# Contains FROM / WORKDIR / COPY / RUN / EXPOSE / CMD as required by Condense.
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY fleethealth/ fleethealth/
COPY config/ config/
COPY transform.py .
EXPOSE 8081
CMD ["python", "transform.py"]
