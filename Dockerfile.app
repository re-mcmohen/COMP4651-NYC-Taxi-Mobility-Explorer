FROM python:3.13.7-slim-bookworm@sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d
WORKDIR /project
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/project
COPY requirements-app.txt .
RUN pip install --no-cache-dir -r requirements-app.txt
COPY . .
RUN cp scripts/container_entrypoint.sh /usr/local/bin/taxi-entrypoint && chmod +x /usr/local/bin/taxi-entrypoint
ENTRYPOINT ["taxi-entrypoint"]
CMD ["python","-m","streamlit","run","app/Home.py","--server.address=0.0.0.0","--server.port=8501","--server.headless=true","--browser.gatherUsageStats=false"]
