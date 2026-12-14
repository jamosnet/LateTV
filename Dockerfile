# LateTV 容器版：Python 3.8 + ffmpeg（apt）+ N_m3u8DL-RE（官方 linux-x64 构建）
# 注：Python 3.8 官方镜像止于 bullseye，而 Debian 11 已 EOL——软件源指向归档站
FROM python:3.8-slim-bullseye

# 下载器版本与 Windows zip 打包保持一致，升级只改这一个 URL
ARG DLRE_URL=https://github.com/nilaoda/N_m3u8DL-RE/releases/download/v0.6.0-beta/N_m3u8DL-RE_v0.6.0-beta_linux-x64_20260629.tar.gz

RUN sed -i -e 's|deb.debian.org|archive.debian.org|g' \
           -e 's|security.debian.org|archive.debian.org|g' \
           -e '/bullseye-updates/d' /etc/apt/sources.list \
    && printf 'Acquire::Check-Valid-Until "false";\n' > /etc/apt/apt.conf.d/99archive \
    && apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fL "$DLRE_URL" | tar -xz -C /usr/local/bin \
    && chmod +x /usr/local/bin/N_m3u8DL-RE

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# git clone 构建场景没有私有 tasks.json，用示例三频道顶上
RUN test -f tasks.json || cp tasks.example.json tasks.json

EXPOSE 8000
# 启动前兜底补 tasks.json（挂载空目录进来的场景）
CMD ["sh", "-c", "[ -f tasks.json ] || cp tasks.example.json tasks.json; exec python latetv.py"]
