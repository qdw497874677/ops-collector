FROM eclipse-temurin:21-jre-alpine

# Copy JAR and config
COPY target/gateway-1.0.0.jar /app/gateway.jar
COPY config/application.yaml /app/config/

# JVM optimization
ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=200"

# Expose ports
# 4317: OTLP gRPC
# 4318: OTLP HTTP
# 13133: Health check
EXPOSE 4317 4318 13133

# Health check
HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
    CMD wget -q -s --spider http://localhost:13133/health || exit 1

# Entry point
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/gateway.jar server /app/config/application.yaml"]
