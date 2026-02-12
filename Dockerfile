FROM eclipse-temurin:21-jre-alpine
COPY target/otel-gateway.jar /app/otel-gateway.jar
COPY config/application.yaml /app/config/

ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=200"

EXPOSE 4317 4318 13133

HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
    CMD curl -f http://localhost:13133/health || exit 1

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/otel-gateway.jar server /app/config/application.yaml"]
