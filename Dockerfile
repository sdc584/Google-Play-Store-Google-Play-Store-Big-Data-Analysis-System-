# Google Play Store 大数据分析系统 Docker镜像
FROM openjdk:8-jdk-alpine

# 维护者信息
LABEL maintainer="BigData Team <team@bigdata.com>"
LABEL description="Google Play Store Big Data Analysis System"
LABEL version="1.0.0"

# 设置工作目录
WORKDIR /app

# 安装必要的系统包
RUN apk add --no-cache \
    bash \
    curl \
    wget \
    python3 \
    py3-pip \
    && rm -rf /var/cache/apk/*

# 设置环境变量
ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk
ENV SPARK_HOME=/opt/spark
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

# 下载并安装Spark
RUN wget -q https://archive.apache.org/dist/spark/spark-3.3.0/spark-3.3.0-bin-hadoop3.tgz \
    && tar -xzf spark-3.3.0-bin-hadoop3.tgz \
    && mv spark-3.3.0-bin-hadoop3 /opt/spark \
    && rm spark-3.3.0-bin-hadoop3.tgz

# 下载并安装Hadoop
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.3.1/hadoop-3.3.1.tar.gz \
    && tar -xzf hadoop-3.3.1.tar.gz \
    && mv hadoop-3.3.1 /opt/hadoop \
    && rm hadoop-3.3.1.tar.gz

# 创建必要的目录
RUN mkdir -p /app/logs \
    && mkdir -p /app/data \
    && mkdir -p /app/output \
    && mkdir -p /app/results \
    && mkdir -p /opt/hadoop/logs

# 复制应用程序文件
COPY target/google-playstore-analysis-1.0.0.jar /app/app.jar
COPY src/main/resources/application.yml /app/application.yml
COPY docker/start.sh /app/start.sh
COPY docker/hadoop-config/ /opt/hadoop/etc/hadoop/

# 设置权限
RUN chmod +x /app/start.sh

# 暴露端口
EXPOSE 8080 9000 9870 8088 19888

# 健康检查
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/api/system-status || exit 1

# 启动命令
CMD ["/app/start.sh"]
