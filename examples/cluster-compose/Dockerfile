# Cluster demo Spring Boot App container image (HTTP API and Actuator management port 8080).
# 集群示例 Spring Boot App 容器镜像（HTTP 接口与 Actuator 管理端口 8080）。
# Build prerequisite: mvn package -DskipTests
# 构建前置步骤：先在当前示例目录执行 mvn package -DskipTests 生成 target/app.jar。

# Stage 1: extract Spring Boot layered JAR so dependencies cache separately from application classes.
# 阶段 1：按 Spring Boot 分层模式解压 JAR，使依赖层与应用业务类分开缓存。
FROM eclipse-temurin:17-jre AS extractor
WORKDIR /build
COPY target/app.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --destination extracted

# Stage 2: minimal JRE runtime with curl (for HEALTHCHECK) and non-root user app (UID/GID 10001).
# 阶段 2：最小 JRE 运行镜像，安装 curl 供健康检查使用，并创建非 root 用户 app（UID/GID 10001）。
FROM eclipse-temurin:17-jre

RUN apt-get update \
  && apt-get install -y --no-install-recommends curl \
  && rm -rf /var/lib/apt/lists/* \
  && groupadd --gid 10001 app \
  && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
# Copy layers from least- to most-frequently changed for optimal Docker build cache reuse.
# 按变更频率由低到高复制分层目录，最大化 Docker 镜像层缓存命中率。
COPY --from=extractor --chown=app:app /build/extracted/dependencies/ ./
COPY --from=extractor --chown=app:app /build/extracted/spring-boot-loader/ ./
COPY --from=extractor --chown=app:app /build/extracted/snapshot-dependencies/ ./
COPY --from=extractor --chown=app:app /build/extracted/application/ ./

# Operator hook for passing additional JVM flags at container startup.
# 供运维在启动容器时按需追加额外 JVM 参数的环境变量入口。
ENV JAVA_OPTS=""

# Run unprivileged as UID/GID 10001 and expose HTTP API / Actuator port 8080.
# 以非特权用户 app（UID/GID 10001）运行，并暴露 HTTP 接口与 Actuator 端口 8080。
USER app
EXPOSE 8080

# Container liveness check against the Spring Boot Actuator liveness endpoint.
# 通过 Spring Boot Actuator 存活端点执行容器健康检查。
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://localhost:8080/actuator/health/liveness || exit 1

# Use exec so JVM is PID 1 and receives SIGTERM directly; cap heap (65%) and direct memory (256m), exit fast on OOM.
# 使用 exec 让 JVM 成为 PID 1 以直接接收 SIGTERM；限制堆内存上限为 65%、直接内存上限为 256m，OOM 时立即退出。
ENTRYPOINT ["sh", "-c", "exec java -XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError $JAVA_OPTS -jar /app/app.jar \"$@\"", "zeta-cluster-app"]
