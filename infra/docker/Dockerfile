# One image definition for every JVM process of the experiment (generator, collector, pipelines).
# Build context: the repository root, after `./gradlew installDist` (see .dockerignore). Example:
#   docker build -f infra/docker/Dockerfile --build-arg MODULE=collector \
#     --build-arg MAIN_CLASS=com.example.mvno.collector.CollectorMain -t mvno/collector .
# JVM flags come only from JAVA_OPTS (set per service in infra/docker-compose.yml from infra/.env), so they are
# visible in `docker inspect` and recorded in summary.json.
ARG BASE_IMAGE=eclipse-temurin:25.0.5.1_2-jdk
FROM ${BASE_IMAGE}
ARG MODULE
ARG MAIN_CLASS
LABEL org.opencontainers.image.title="mvno-${MODULE}" \
      org.opencontainers.image.description="Thesis experiment: ${MODULE}"
COPY ${MODULE}/build/install/${MODULE}/lib/ /app/lib/
ENV MAIN_CLASS=${MAIN_CLASS} \
    JAVA_OPTS=""
WORKDIR /app
# exec: java is PID 1 and gets SIGTERM directly (clean shutdown); arguments are passed on (generator --estimate).
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp '/app/lib/*' $MAIN_CLASS \"$@\"", "--"]
