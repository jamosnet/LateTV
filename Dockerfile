# LateTV 容器版：程序装镜像内 /opt/latetv，数据卷挂 /data（LATETV_DATA_DIR）
# 业界标准形态：升级镜像自动换新代码，数据卷不动；Windows 侧行为零变化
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

# 程序文件：镜像内固定位置，模板/静态资源/下载器都随镜像走
WORKDIR /opt/latetv
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

ENV LATETV_DATA_DIR=/data
EXPOSE 8000
# 首次运行自动补缺配置：空数据卷直接可用，无需预备任何文件；
# 数据卷已有文件一律不动（用户改过的配置永不丢失）
CMD ["sh", "-c", "mkdir -p \"$LATETV_DATA_DIR\"; \
      [ -f \"$LATETV_DATA_DIR/tasks.json\" ] || cp tasks.example.json \"$LATETV_DATA_DIR/tasks.json\"; \
      [ -f \"$LATETV_DATA_DIR/latetv.json\" ] || cp latetv.json \"$LATETV_DATA_DIR/latetv.json\"; \
      exec python latetv.py"]
