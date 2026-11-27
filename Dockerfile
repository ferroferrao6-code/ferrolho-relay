FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
EXPOSE 7860
CMD sh -c "exec gunicorn --worker-class gthread --workers 1 --threads 32 --timeout 0 --bind 0.0.0.0:${PORT:-7860} app:app"
