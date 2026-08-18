FROM node:22-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    BGUTIL_PROVIDER_URL=http://127.0.0.1:4416 \
    BGUTIL_SERVER_DIR=/opt/bgutil/server \
    BGUTIL_AUTO_START=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-pip ffmpeg ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip3 install --break-system-packages -r requirements.txt

# Build the BgUtils PO-token provider used by yt-dlp.
RUN git clone --depth 1 --branch 1.3.1 \
    https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git \
    /opt/bgutil \
    && cd /opt/bgutil/server \
    && npm ci \
    && npx tsc

COPY main.py ./main.py

EXPOSE 10000

CMD ["bash", "-lc", "node /opt/bgutil/server/build/main.js --port 4416 >/tmp/bgutil.log 2>&1 & exec python3 -m uvicorn main:app --host 0.0.0.0 --port ${PORT:-10000}"]
