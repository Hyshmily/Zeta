# Zeta Worker 集群的决策面。App 通过下面的流端口连入：上报流入，HOT/COOL 决策与心跳流出，无 broker。
# Zeta Worker — the cluster's decision plane. Apps connect to the stream port below (reports in,
# HOT/COOL decisions and heartbeats out); no broker.
#
# 构建前提：本 Dockerfile 复制已打包的 JAR，因此先打包：
#   mvn clean package -pl worker -am
#   docker build -t zeta-worker worker/
# Build prerequisite — this Dockerfile copies the packaged JAR, so package first:
#   mvn clean package -pl worker -am
#   docker build -t zeta-worker worker/
FROM eclipse-temurin:17-jre

# 安装 curl 供下面的 HEALTHCHECK 使用：temurin 的 JRE 镜像不保证运行包里带 curl。
# curl backs the HEALTHCHECK below. Install it explicitly: the temurin JRE image does not guarantee
# curl in its runtime package set.
RUN apt-get update \
  && apt-get install -y --no-install-recommends curl \
  && rm -rf /var/lib/apt/lists/* \
  && groupadd --gid 10001 zeta \
  && useradd --uid 10001 --gid zeta --no-create-home --shell /usr/sbin/nologin zeta

WORKDIR /app
COPY --chown=zeta:zeta target/zeta-worker-*.jar app.jar

# Epoch 存储：Worker 每次启动都会抬高 epoch，App 会拒绝没有抬高 epoch 的实例发出的决策。
# 把卷挂到 /var/lib/zeta（docker-compose.yml 把 worker_epoch 映射到这里）；新建的命名卷会继承
# 镜像中该目录的属主，因此不需要额外 chown。
# Epoch storage: the Worker raises its epoch on every start and Apps reject decisions from an
# incarnation that does not raise it. Mount a volume at /var/lib/zeta (docker-compose.yml maps
# worker_epoch here); a fresh named volume inherits this directory's ownership from the image.
RUN mkdir -p /var/lib/zeta && chown zeta:zeta /var/lib/zeta
ENV ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch

USER zeta

# 9090 是流端口（App 上行、决策与心跳下行），8080 是管理端口（健康检查）。
# 9090 is the stream port (App uplink, decisions and heartbeats down); 8080 is management/health.
EXPOSE 8080 9090

# 运维逃生口（例如 JAVA_OPTS=-Xmx512m）。默认留空：JVM 会按容器限额自行决定堆大小（UseContainerSupport）。
# Operational escape hatch (e.g. JAVA_OPTS=-Xmx512m). Unset by default: the JVM sizes its heap from
# the container limit on its own (UseContainerSupport).
ENV JAVA_OPTS=""

# 只做存活探针：重启会丢弃内存中的窗口并抬高 epoch，因此不能因为进程自己能恢复的问题而重启。
# 就绪状态由 Spring 上下文决定；流端口绑定失败会直接启动失败，不会谎报就绪。
# Liveness only: a restart discards the in-memory windows and raises the epoch, so it must not be
# triggered by anything the process can recover from on its own. Readiness is the context state, and
# the stream endpoint fails startup when its port cannot be bound.
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://localhost:8080/actuator/health/liveness || exit 1

# exec 让 java 成为 PID 1（SIGTERM 直达 JVM）；"$@" 透传 docker run / k8s args，zeta-worker 占住 $0。
# exec keeps java as PID 1; "$@" relays docker run / k8s args, zeta-worker occupies $0.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar \"$@\"", "zeta-worker"]
