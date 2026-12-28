FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir 'aiohttp>=3.10,<4' 'async-timeout>=4,<6' 'paho-mqtt==2.1.0' 'cryptography>=44,<50' && pip check
COPY golmar /app/golmar
COPY bridge.py /app/
CMD ["python", "-u", "bridge.py"]
