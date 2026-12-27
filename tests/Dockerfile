FROM debian:trixie-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pil python3-docx python3-reportlab python3-psycopg2 fonts-dejavu-core nginx openssl \
    && rm -rf /var/lib/apt/lists/*

COPY *.py /
COPY downloads.conf /
CMD ["python3", "-u", "/integration.py"]
