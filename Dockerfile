# 离线检定站 · 压力探头校准表归档 API
# 仅使用 Python 标准库，构建期无需 pip 访问网络。
FROM python:3.11-slim-bookworm

LABEL org.opencontainers.image.title="pressure-probe-calibration-archive" \
      org.opencontainers.image.description="离线检定站压力探头校准表单实例 API（上传提交/下载/待复检/旧版回收/崩溃恢复）"

WORKDIR /app

# 先拷贝代码（无第三方依赖）
COPY app/ /app/app/

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data \
    HOST=0.0.0.0 \
    LISTEN_PORTS=8000,8080 \
    HEALTH_PORT=8000 \
    MAX_UPLOAD_BYTES=134217728

# 数据目录（Compose 以 ./data 绑定挂载覆盖）
RUN mkdir -p /data

EXPOSE 8000 8080

# 容器内健康检查：请求 /healthz
HEALTHCHECK --interval=5s --timeout=4s --start-period=3s --retries=12 \
    CMD ["python", "/app/app/server.py", "--healthcheck"]

# 单实例前台进程；SIGTERM 由服务自行优雅收尾，写入均为原子 fsync 协议
CMD ["python", "/app/app/server.py"]
