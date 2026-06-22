# 自定义 Flink 镜像：在官方 Flink 1.20 基础上预置链路所需的全部 SQL 连接器
# 连接器版本受 .env 控制（build args），与 docker-compose.yml 保持一致
ARG FLINK_VERSION=1.20-java17
FROM flink:${FLINK_VERSION}

ARG FLINK_KAFKA_CONNECTOR=3.3.0-1.20
ARG FLINK_CDC_VERSION=3.6.0
ARG MYSQL_JDBC_VERSION=8.4.0
ARG STARROCKS_FLINK_CONNECTOR=1.2.14_flink-1.20

ARG MVN=https://repo1.maven.org/maven2
ENV LIB=/opt/flink/lib

USER root

# 1) Kafka SQL 连接器（source/sink）
ADD ${MVN}/org/apache/flink/flink-sql-connector-kafka/${FLINK_KAFKA_CONNECTOR}/flink-sql-connector-kafka-${FLINK_KAFKA_CONNECTOR}.jar ${LIB}/
# 2) MySQL CDC SQL 连接器（注意：因 GPL 许可，jar 内不含 MySQL JDBC 驱动）
ADD ${MVN}/org/apache/flink/flink-sql-connector-mysql-cdc/${FLINK_CDC_VERSION}/flink-sql-connector-mysql-cdc-${FLINK_CDC_VERSION}.jar ${LIB}/
# 3) MySQL JDBC 驱动（mysql-cdc 运行时需要，单独补）
ADD ${MVN}/com/mysql/mysql-connector-j/${MYSQL_JDBC_VERSION}/mysql-connector-j-${MYSQL_JDBC_VERSION}.jar ${LIB}/
# 4) StarRocks Flink 连接器（sink，整条链路的写出端）
ADD ${MVN}/com/starrocks/flink-connector-starrocks/${STARROCKS_FLINK_CONNECTOR}/flink-connector-starrocks-${STARROCKS_FLINK_CONNECTOR}.jar ${LIB}/

# ADD 远程文件默认 root:root 600，改为所有人可读，并交还给 flink 用户
RUN chmod 644 ${LIB}/flink-sql-connector-kafka-${FLINK_KAFKA_CONNECTOR}.jar \
              ${LIB}/flink-sql-connector-mysql-cdc-${FLINK_CDC_VERSION}.jar \
              ${LIB}/mysql-connector-j-${MYSQL_JDBC_VERSION}.jar \
              ${LIB}/flink-connector-starrocks-${STARROCKS_FLINK_CONNECTOR}.jar \
 && chown flink:flink ${LIB}/*.jar

USER flink
