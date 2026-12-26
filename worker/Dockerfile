# Zeta Worker — cluster decision plane (stream port 9090, management port 8080).
# Build prerequisite: mvn clean package -pl worker -am
#                     docker build -t zeta-worker worker/

FROM eclipse-temurin:17-jre AS extractor
WORKDIR /build
COPY target/zeta-worker-*-exec.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --destination extracted

FROM eclipse-temurin:17-jre

RUN apt-get update \
  && apt-get install -y --no-install-recommends curl \
  && rm -rf /var/lib/apt/lists/* \
  && groupadd --gid 10001 zeta \
  && useradd --uid 10001 --gid zeta --no-create-home --shell /usr/sbin/nologin zeta \
  && mkdir -p /var/lib/zeta \
  && chown zeta:zeta /var/lib/zeta

WORKDIR /app
COPY --from=extractor --chown=zeta:zeta /build/extracted/dependencies/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/spring-boot-loader/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/snapshot-dependencies/ ./
COPY --from=extractor --chown=zeta:zeta /build/extracted/application/ ./

ENV ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/ \
  JAVA_OPTS=""

USER zeta

EXPOSE 8080 9090

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -fsS http://localhost:8080/actuator/health/liveness || exit 1

ENTRYPOINT ["sh", "-c", "exec java -XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError $JAVA_OPTS -jar /app/app.jar \"$@\"", "zeta-worker"]
