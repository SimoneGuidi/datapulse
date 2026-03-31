# ============================================================
# DataPulse — Flask Dashboard Dockerfile
# ============================================================

FROM python:3.11-slim

WORKDIR /app

# Installa dipendenze Python prima di copiare il codice:
# questo layer è cacheable — Docker non lo riesegue
# se requirements.txt non cambia.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copia il codice applicativo
COPY app.py ./
COPY templates/ ./templates/

# La cartella data/ viene montata come volume da docker-compose
RUN mkdir -p /app/data/output

# Porta esposta (mappata su 5001 nell'host tramite docker-compose)
EXPOSE 5001

# Variabile d'ambiente: path della cartella output Spark
ENV OUTPUT_DIR=/app/data/output

# Avvia il server Flask
CMD ["python", "app.py"]
