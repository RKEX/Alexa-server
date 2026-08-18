FROM node:22-bookworm

ENV PYTHONUNBUFFERED=1
ENV PIP_NO_CACHE_DIR=1

ENV BGUTIL_PROVIDER_URL=http://127.0.0.1:4416
ENV BGUTIL_SERVER_DIR=/opt/bgutil/server
ENV BGUTIL_AUTO_START=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 \
    python3-pip \
    ffmpeg \
    ca-certificates \
    git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./requirements.txt

RUN pip3 install --break-system-packages -r requirements.txt

# ==========================================
# BGUTIL PO-TOKEN PROVIDER
# ==========================================

RUN git clone \
    --depth 1 \
    --single-branch \
    --branch 1.3.1 \
    https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git \
    /opt/bgutil

RUN cd /opt/bgutil/server \
    && npm ci --omit=dev \
    && npm ci \
    && npx tsc \
    && test -f /opt/bgutil/server/build/main.js

# ==========================================
# APPLICATION
# ==========================================

# 🚀 FIX: Copying cookies and auth files along with main.py
COPY main.py cookies.txt* browser.json* oauth.json* ./

# Verify everything before starting
RUN test -f /opt/bgutil/server/build/main.js \
    && node --version \
    && python3 --version

EXPOSE 10000

CMD ["bash", "-lc", \
"node /opt/bgutil/server/build/main.js --port 4416 > /tmp/bgutil.log 2>&1 & \
sleep 2; \
echo '========== BGUTIL LOG =========='; \
cat /tmp/bgutil.log; \
echo '================================'; \
exec python3 -m uvicorn main:app --host 0.0.0.0 --port ${PORT:-10000}"]