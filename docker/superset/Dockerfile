# 自定义 Superset 镜像：在官方镜像基础上加装 StarRocks SQLAlchemy 方言
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}

USER root
# starrocks 方言 → 连接串 starrocks://user@host:9030/catalog.db
RUN pip install --no-cache-dir starrocks
USER superset
