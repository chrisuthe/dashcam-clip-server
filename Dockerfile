FROM python:3.13-alpine

RUN adduser -D -u 1000 dashcam && mkdir /data && chown dashcam /data
COPY dashcam_server.py /app/dashcam_server.py

USER dashcam
ENV PYTHONUNBUFFERED=1
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s CMD \
    python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3)"
CMD ["python", "/app/dashcam_server.py"]
