package com.example.flink;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Flink 임베디드 실행 - 지연시간 측정 PoC
 *
 * 실행: ./gradlew run
 * 웹 UI: http://localhost:8081
 */
public class LatencyTestJob {

    // 테스트 설정
    private static final int EVENTS_PER_SECOND = 1000;  // 초당 이벤트 수
    private static final int TEST_DURATION_SECONDS = 30; // 테스트 시간
    private static final int PARALLELISM = 4;            // 병렬도
    private static final long TOTAL_EVENTS = (long) EVENTS_PER_SECOND * TEST_DURATION_SECONDS;

    public static void main(String[] args) throws Exception {

        System.out.println("Starting Flink Latency PoC");
        System.out.println("   Events/sec: " + EVENTS_PER_SECOND);
        System.out.println("   Duration: " + TEST_DURATION_SECONDS + "s");
        System.out.println("   Parallelism: " + PARALLELISM);
        System.out.println();

        // Flink 로컬 환경 설정 (웹 UI 포함)
        Configuration config = new Configuration();
        config.set(RestOptions.PORT, 8081);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
        env.setParallelism(PARALLELISM);

        // 버퍼 타임아웃 최소화 (지연시간 최적화 핵심!)
        env.setBufferTimeout(1); // 1ms

        // DataGeneratorSource 사용 (Flink 2.x 호환)
        GeneratorFunction<Long, TimestampedEvent> generatorFunction = index ->
                new TimestampedEvent(
                        UUID.randomUUID().toString().substring(0, 8),
                        "payload-" + index
                );

        DataGeneratorSource<TimestampedEvent> generatorSource = new DataGeneratorSource<>(
                generatorFunction,
                TOTAL_EVENTS,
                RateLimiterStrategy.perSecond(EVENTS_PER_SECOND),
                Types.POJO(TimestampedEvent.class)
        );

        // 파이프라인 구성
        DataStream<TimestampedEvent> source = env
                .fromSource(generatorSource,
                        org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                        "Event Generator");

        DataStream<TimestampedEvent> withIngress = source
                .map(new IngressTimestampMapper())
                .name("Ingress Timestamp");

        DataStream<TimestampedEvent> processed = withIngress
                .keyBy(TimestampedEvent::getId)
                .map(new BusinessLogicMapper())  // 실제 비즈니스 로직 시뮬레이션
                .name("Business Logic");

        DataStream<TimestampedEvent> withEgress = processed
                .map(new EgressTimestampMapper())
                .name("Egress Timestamp");

        // Sink - 통계 수집 및 출력
        withEgress.map(new StatisticsMapper()).name("Statistics").print();

        // 실행
        System.out.println("Flink Web UI: http://localhost:8081");
        System.out.println("Running test...\n");

        env.execute("Flink Latency PoC");
    }

    /**
     * Flink 진입 시간 기록
     */
    public static class IngressTimestampMapper implements MapFunction<TimestampedEvent, TimestampedEvent> {
        @Override
        public TimestampedEvent map(TimestampedEvent event) {
            event.setFlinkIngressNanos(System.nanoTime());
            return event;
        }
    }

    /**
     * 비즈니스 로직 시뮬레이션
     * 실제 로직으로 교체하세요
     */
    public static class BusinessLogicMapper extends RichMapFunction<TimestampedEvent, TimestampedEvent> {
        @Override
        public TimestampedEvent map(TimestampedEvent event) throws Exception {
            // 실제 비즈니스 로직 시뮬레이션
            // 예: JSON 파싱, 변환, 집계 등

            // 간단한 연산
            String processed = event.getData().toUpperCase();
            event.setData(processed);

            return event;
        }
    }

    /**
     * 처리 완료 시간 기록
     */
    public static class EgressTimestampMapper implements MapFunction<TimestampedEvent, TimestampedEvent> {
        @Override
        public TimestampedEvent map(TimestampedEvent event) {
            event.setProcessedTimeNanos(System.nanoTime());
            return event;
        }
    }

    /**
     * 통계 수집 Mapper
     */
    public static class StatisticsMapper extends RichMapFunction<TimestampedEvent, String> {
        private transient AtomicLong count;
        private transient long totalLatencyMicros;
        private transient long maxLatencyMicros;
        private transient long minLatencyMicros;

        @Override
        public void open(OpenContext openContext) {
            count = new AtomicLong(0);
            totalLatencyMicros = 0;
            maxLatencyMicros = 0;
            minLatencyMicros = Long.MAX_VALUE;
        }

        @Override
        public String map(TimestampedEvent event) {
            long latencyMicros = (long) (event.getFlinkProcessingTimeMs() * 1000);
            count.incrementAndGet();
            totalLatencyMicros += latencyMicros;
            maxLatencyMicros = Math.max(maxLatencyMicros, latencyMicros);
            minLatencyMicros = Math.min(minLatencyMicros, latencyMicros);

            // 진행 상황 출력 (10000개마다)
            if (count.get() % 10000 == 0) {
                double avgMs = (totalLatencyMicros / count.get()) / 1000.0;
                return String.format("[Task %d] Processed: %d, Avg: %.3fms, Min: %.3fms, Max: %.3fms",
                        getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(),
                        count.get(),
                        avgMs,
                        minLatencyMicros / 1000.0,
                        maxLatencyMicros / 1000.0);
            }
            return null;
        }
    }
}
