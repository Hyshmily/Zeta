# Zeta Worker — cluster decision plane (gRPC stream port 9090, Actuator management port 8080).
# Zeta Worker 集群决策面容器镜像（gRPC 流端口 9090，Actuator 管理端口 8080）。
# Build prerequisite: mvn clean package -pl worker -am
#                     docker build -t zeta-worker worker/
# 构建前置步骤：先执行 mvn clean package -pl worker -am 生成 worker/target/zeta-worker-*-exec.jar，
#              再执行 docker build -t zeta-worker worker/ 构建镜像。

# Stage 1: extract Spring Boot layered JAR so dependencies cache separately from application classes.
# 阶段 1：按 Spring Boot 分层模式解压 JAR，使依赖层与应用类分开缓存。
FROM eclipse-temurin:17-jre AS extractor
WORKDIR /build
COPY target/zeta-worker-*-exec.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --destination extracted

# Stage 2: minimal JRE runtime with curl (for HEALTHCHECK), non-root user zeta (10001), and epoch directory.
# 阶段 2：最小 JRE 运行镜像，安装 curl 供健康检查使用，创建非 root 用户 zeta（UID/GID 10001）及 epoch 持久化目录。
FROM eclipse-temurin:17-jre

# Apply Ubuntu security updates, install curl for HEALTHCHECK, and drop the unused pebble binary
# baked into the base image (no package owns it, so apt cannot update it).
# 应用 Ubuntu 安全更新、安装 curl 供健康检查使用，并移除基础镜像内置且无软件包归属的 pebble 二进制（apt 无法更新它）。
RUN apt-get update \
  && DEBIAN_FRONTEND=noninteractive apt-get -y upgrade \
  && apt-get install -y --no-install-recommends curl \
  && rm -rf /var/lib/apt/lists/* \
  && rm -f /usr/bin/pebble \
  && groupadd --gid 10001 zeta \
  && useradd --uid 10001 --gid zeta --no-create-home --shell /usr/sbin/nologin zeta \
  && mkdir -p /var/lib/zeta \
  && chown zeta:zeta /var/lib/zeta

WORKDIR /app
# Copy layers from least- to most-frequently changed for optimal Docker build cache reuse.
# 按变更频率由低到高复制分层目录，最大化镜像层缓存命中率。
COPY --from=extractor --chown=zeta:zeta /build/extracted/dependencies/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/spring-boot-loader/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/snapshot-dependencies/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/application/ ./

# Default epoch file path, hot-reloaded external config directory, and operator JVM override hook.
# 默认 epoch 持久化文件路径、支持热加载的外部配置目录，以及供运维追加 JVM 参数的 JAVA_OPTS 环境变量。
ENV ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/ \
  JAVA_OPTS=""

# Run unprivileged as UID/GID 10001; expose management (8080) and gRPC stream (9090) ports.
# 以非特权用户 zeta（UID/GID 10001）运行；暴露管理端口 8080 与 gRPC 流端口 9090。
USER zeta

EXPOSE 8080 9090

# Container liveness check against the Spring Boot Actuator liveness endpoint.
# 通过 Spring Boot Actuator 存活端点执行容器健康检查。
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://localhost:8080/actuator/health/liveness || exit 1

# Use exec so JVM is PID 1 and receives SIGTERM directly; cap heap (65%) and direct memory (256m), exit fast on OOM.
# 使用 exec 让 JVM 成为 PID 1 以直接接收 SIGTERM；限制堆内存上限为 65%、直接内存上限为 256m，OOM 时立即退出。
ENTRYPOINT ["sh", "-c", "exec java -XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError $JAVA_OPTS -jar /app/app.jar \"$@\"", "zeta-worker"]
