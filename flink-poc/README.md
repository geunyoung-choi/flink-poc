# Flink Latency PoC

15ms SLA 검증을 위한 Flink 임베디드 실행 프로젝트입니다.

## 요구사항

- Java 11+
- Gradle 7+ (또는 Gradle Wrapper 사용)

## 실행 방법

```bash
# Gradle Wrapper로 실행
./gradlew run

# 또는 JAR 빌드 후 실행
./gradlew build
java -jar build/libs/flink-poc-1.0-SNAPSHOT.jar
```

## Flink Web UI

실행 후 http://localhost:8081 에서 Flink 대시보드를 확인할 수 있습니다.

## 테스트 설정 변경

`LatencyTestJob.java`에서 다음 값을 조정할 수 있습니다:

```java
private static final int EVENTS_PER_SECOND = 1000;   // 초당 이벤트 수
private static final int TEST_DURATION_SECONDS = 30; // 테스트 시간
private static final int PARALLELISM = 4;            // 병렬도
```

## 측정 지표

- **Flink Processing Time**: Flink 내부에서의 처리 시간
- **End-to-End Latency**: 이벤트 생성부터 처리 완료까지 전체 시간
- **P50, P90, P95, P99**: 백분위 지연시간
- **15ms SLA Compliance**: 15ms 미만 처리된 이벤트 비율

## 비즈니스 로직 추가

`BusinessLogicMapper` 클래스에 실제 비즈니스 로직을 추가하세요:

```java
public static class BusinessLogicMapper extends RichMapFunction<TimestampedEvent, TimestampedEvent> {
    @Override
    public TimestampedEvent map(TimestampedEvent event) throws Exception {
        // 여기에 실제 로직 추가
        // - JSON 파싱
        // - 데이터 변환
        // - 외부 캐시 조회 등
        return event;
    }
}
```

## 지연시간 튜닝 포인트

1. **Buffer Timeout**: `env.setBufferTimeout(1)` - 낮을수록 지연 감소
2. **Parallelism**: 적절한 병렬도 설정
3. **State Backend**: 상태가 많으면 RocksDB 고려
4. **Network Buffer**: 대용량 처리 시 조정 필요

## Kafka 연동

Kafka 소스 사용 시 `build.gradle`에서 Kafka 커넥터 주석 해제 후:

```java
KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
    .setBootstrapServers("localhost:9092")
    .setTopics("input-topic")
    .setGroupId("flink-poc")
    .setStartingOffsets(OffsetsInitializer.latest())
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .build();
```

## 예상 결과

로컬 환경에서 간단한 로직 기준:
- P50: < 1ms
- P99: < 5ms
- 15ms SLA: 99%+ 달성

실제 프로덕션에서는 네트워크, 직렬화, Sink 지연이 추가됩니다.
