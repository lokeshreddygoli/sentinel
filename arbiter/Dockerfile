# syntax=docker/dockerfile:1
# Build context must be repository root so arbiter/common can access proto/.
FROM eclipse-temurin:21-jdk@sha256:c861c938f5ca89b5f2c22ac53d1dc270a1b029bace4fbccb6aa7966d569656d0 AS builder
WORKDIR /workspace

COPY proto ./proto
COPY arbiter/gradlew arbiter/gradlew.bat arbiter/build.gradle.kts arbiter/settings.gradle.kts arbiter/gradle.properties ./arbiter/
COPY arbiter/gradle ./arbiter/gradle
COPY arbiter/common/build.gradle.kts ./arbiter/common/
COPY arbiter/policy-engine/build.gradle.kts ./arbiter/policy-engine/
COPY arbiter/lease-manager/build.gradle.kts ./arbiter/lease-manager/
COPY arbiter/forecast-service/build.gradle.kts ./arbiter/forecast-service/
COPY arbiter/rbac-abac/build.gradle.kts ./arbiter/rbac-abac/
COPY arbiter/application/build.gradle.kts ./arbiter/application/

COPY arbiter/common/src ./arbiter/common/src
COPY arbiter/policy-engine/src ./arbiter/policy-engine/src
COPY arbiter/lease-manager/src ./arbiter/lease-manager/src
COPY arbiter/forecast-service/src ./arbiter/forecast-service/src
COPY arbiter/rbac-abac/src ./arbiter/rbac-abac/src
COPY arbiter/application/src ./arbiter/application/src

WORKDIR /workspace/arbiter
RUN chmod +x ./gradlew && ./gradlew :application:bootJar --no-daemon -x test

FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70
RUN addgroup -g 10001 -S sentinel && adduser -u 10001 -S sentinel -G sentinel
WORKDIR /app

COPY --from=builder /workspace/arbiter/application/build/libs/*.jar /app/arbiter.jar
RUN mkdir -p /app/data/archives && chown -R 10001:10001 /app
USER 10001:10001

EXPOSE 8080 9090
HEALTHCHECK --interval=10s --timeout=3s --start-period=25s --retries=6 \
  CMD wget -qO- http://127.0.0.1:8080/actuator/health || exit 1

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/arbiter.jar"]
