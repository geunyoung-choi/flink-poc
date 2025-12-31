# Flink Job Docker Image
FROM eclipse-temurin:21-jre

WORKDIR /app

# 빌드된 fat jar 복사
COPY build/libs/*-SNAPSHOT.jar app.jar

# Flink Web UI 포트
EXPOSE 8081

# 환경변수 (K8s에서 오버라이드 가능)
ENV BOOTSTRAP_SERVERS=kafka:9092
ENV INPUT_TOPIC=flink-input
ENV OUTPUT_TOPIC=flink-output
ENV PARALLELISM=4

ENTRYPOINT ["java", "-cp", "app.jar", "com.example.flink.KafkaLatencyTestJob"]
