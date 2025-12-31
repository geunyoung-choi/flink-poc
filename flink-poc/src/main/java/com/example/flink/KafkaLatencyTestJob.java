package com.example.flink;

import com.codahale.metrics.SlidingWindowReservoir;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Kafka 연동 지연시간 측정 Job (Flink Metrics 사용)
 *
 * 실행 순서:
 * 1. docker-compose up -d
 * 2. ./gradlew run -PmainClass=com.example.flink.KafkaLatencyTestJob
 * 3. 다른 터미널에서 Producer 실행: ./gradlew run -PmainClass=com.example.flink.KafkaProducer
 *
 * Kafka UI: http://localhost:8080
 * Flink UI: http://localhost:8081 → Job → Task Managers → Metrics
 */
public class KafkaLatencyTestJob {

    private static final String BOOTSTRAP_SERVERS = getEnv("BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String INPUT_TOPIC = getEnv("INPUT_TOPIC", "flink-input");
    private static final String OUTPUT_TOPIC = getEnv("OUTPUT_TOPIC", "flink-output");
    private static final String GROUP_ID = getEnv("GROUP_ID", "flink-latency-test");
    private static final int PARALLELISM = Integer.parseInt(getEnv("PARALLELISM", "4"));

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }

    public static void main(String[] args) throws Exception {

        System.out.println("Starting Kafka Latency Test Job (with Flink Metrics)");
        System.out.println("   Bootstrap: " + BOOTSTRAP_SERVERS);
        System.out.println("   Input Topic: " + INPUT_TOPIC);
        System.out.println("   Output Topic: " + OUTPUT_TOPIC);
        System.out.println();

        // Flink 환경 설정
        Configuration config = new Configuration();
        config.set(RestOptions.PORT, 8081);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
        env.setParallelism(PARALLELISM);
        env.setBufferTimeout(1); // 1ms - 지연시간 최적화

        // Kafka Source 설정 (연결 안정성 강화)
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics(INPUT_TOPIC)
                .setGroupId(GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                // 연결 안정성 설정
                .setProperty(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000")
                .setProperty(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000")
                .setProperty(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "10000")
                .setProperty(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, "100")
                .setProperty(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "1000")
                .setProperty(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, "100")
                // Fetch 최적화
                .setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1")
                .setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "100")
                .build();

        // Kafka Sink 설정 (연결 안정성 강화)
        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(OUTPUT_TOPIC)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                // Producer 안정성 설정
                .setProperty(ProducerConfig.RETRIES_CONFIG, "3")
                .setProperty(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, "100")
                .setProperty(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, "100")
                .setProperty(ProducerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, "1000")
                .setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000")
                .setProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "60000")
                // 배치 설정 (지연시간 vs 처리량 트레이드오프)
                .setProperty(ProducerConfig.LINGER_MS_CONFIG, "5")
                .setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "16384")
                .build();

        // 파이프라인 구성
        DataStream<String> source = env
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source");

        // JSON 파싱 및 Flink 진입 시간 기록
        DataStream<TimestampedEvent> events = source
                .map(new MapFunction<String, TimestampedEvent>() {
                    private transient ObjectMapper objectMapper;

                    @Override
                    public TimestampedEvent map(String json) throws Exception {
                        if (objectMapper == null) {
                            objectMapper = new ObjectMapper();
                        }
                        TimestampedEvent event = objectMapper.readValue(json, TimestampedEvent.class);
                        event.setFlinkIngressNanos(System.nanoTime());
                        return event;
                    }
                })
                .name("Parse JSON & Ingress Timestamp");

        // 비즈니스 로직 처리
        DataStream<TimestampedEvent> processed = events
                .keyBy(TimestampedEvent::getId)
                .map(new MapFunction<TimestampedEvent, TimestampedEvent>() {
                    @Override
                    public TimestampedEvent map(TimestampedEvent event) {
                        event.setData(event.getData().toUpperCase());
                        return event;
                    }
                })
                .name("Business Logic");

        // 처리 완료 시간 기록 + Metrics 수집
        DataStream<TimestampedEvent> withMetrics = processed
                .map(new LatencyMetricsMapper())
                .name("Latency Metrics");

        // Kafka로 결과 전송
        DataStream<String> output = withMetrics
                .map(new MapFunction<TimestampedEvent, String>() {
                    private transient ObjectMapper objectMapper;

                    @Override
                    public String map(TimestampedEvent event) throws Exception {
                        if (objectMapper == null) {
                            objectMapper = new ObjectMapper();
                        }
                        return objectMapper.writeValueAsString(event);
                    }
                })
                .name("Serialize JSON");

        output.sinkTo(kafkaSink).name("Kafka Sink");

        // 실행
        System.out.println("Flink Web UI: http://localhost:8081");
        System.out.println("  -> Metrics 확인: Job -> Task -> Metrics 탭");
        System.out.println("  -> latencyMicros (p50, p95, p99 등) 검색");
        System.out.println();
        System.out.println("Kafka UI: http://localhost:8080");
        System.out.println("Waiting for messages from topic: " + INPUT_TOPIC);
        System.out.println();

        env.execute("Kafka Latency Test Job");
    }

    /**
     * Flink Metrics를 사용한 지연시간 측정 Mapper
     * 각 Task에서 병렬로 메트릭 수집 - 성능 영향 없음
     */
    public static class LatencyMetricsMapper extends RichMapFunction<TimestampedEvent, TimestampedEvent> {

        private transient Counter eventCounter;
        private transient Counter under15msCounter;
        private transient com.codahale.metrics.Histogram flinkLatencyHistogram;  // Flink 내부 처리 시간
        private transient com.codahale.metrics.Histogram e2eLatencyHistogram;    // E2E 지연시간
        private transient long processedCount;

        @Override
        public void open(OpenContext openContext) {
            // Counter: 총 이벤트 수
            eventCounter = getRuntimeContext()
                    .getMetricGroup()
                    .counter("eventCount");

            // Counter: 15ms 이하 이벤트 수
            under15msCounter = getRuntimeContext()
                    .getMetricGroup()
                    .counter("under15msCount");

            // Flink 내부 처리 시간 Histogram (마이크로초)
            flinkLatencyHistogram = new com.codahale.metrics.Histogram(new SlidingWindowReservoir(10000));

            // E2E 지연시간 Histogram (밀리초)
            e2eLatencyHistogram = new com.codahale.metrics.Histogram(new SlidingWindowReservoir(10000));

            // Gauge: Flink 내부 처리 시간 (마이크로초)
            getRuntimeContext().getMetricGroup()
                    .gauge("flink_p50_us", (Gauge<Long>) () -> (long) flinkLatencyHistogram.getSnapshot().getMedian());
            getRuntimeContext().getMetricGroup()
                    .gauge("flink_p95_us", (Gauge<Long>) () -> (long) flinkLatencyHistogram.getSnapshot().get95thPercentile());
            getRuntimeContext().getMetricGroup()
                    .gauge("flink_p99_us", (Gauge<Long>) () -> (long) flinkLatencyHistogram.getSnapshot().get99thPercentile());
            getRuntimeContext().getMetricGroup()
                    .gauge("flink_max_us", (Gauge<Long>) () -> flinkLatencyHistogram.getSnapshot().getMax());

            // Gauge: E2E 지연시간 (밀리초)
            getRuntimeContext().getMetricGroup()
                    .gauge("e2e_p50_ms", (Gauge<Long>) () -> (long) e2eLatencyHistogram.getSnapshot().getMedian());
            getRuntimeContext().getMetricGroup()
                    .gauge("e2e_p95_ms", (Gauge<Long>) () -> (long) e2eLatencyHistogram.getSnapshot().get95thPercentile());
            getRuntimeContext().getMetricGroup()
                    .gauge("e2e_p99_ms", (Gauge<Long>) () -> (long) e2eLatencyHistogram.getSnapshot().get99thPercentile());
            getRuntimeContext().getMetricGroup()
                    .gauge("e2e_max_ms", (Gauge<Long>) () -> e2eLatencyHistogram.getSnapshot().getMax());

            processedCount = 0;
        }

        @Override
        public TimestampedEvent map(TimestampedEvent event) {
            // Egress 타임스탬프 기록
            event.setProcessedTimeNanos(System.nanoTime());
            long now = System.currentTimeMillis();

            // Flink 내부 처리 시간 (마이크로초)
            double flinkLatencyMs = event.getFlinkProcessingTimeMs();
            long flinkLatencyMicros = (long) (flinkLatencyMs * 1000);

            // E2E 지연시간 (밀리초): Producer 생성 시간 → 현재
            long e2eLatencyMs = now - event.getCreatedTimeMillis();

            // 메트릭 업데이트
            eventCounter.inc();
            flinkLatencyHistogram.update(flinkLatencyMicros);
            e2eLatencyHistogram.update(e2eLatencyMs);
            processedCount++;

            if (flinkLatencyMs < 15.0) {
                under15msCounter.inc();
            }

            // 주기적 로그 출력 (1000개마다)
            if (processedCount % 1000 == 0) {
                var flinkSnap = flinkLatencyHistogram.getSnapshot();
                var e2eSnap = e2eLatencyHistogram.getSnapshot();
                System.out.printf("  [Task %d] Processed: %d%n",
                        getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(), processedCount);
                System.out.printf("    Flink: p50=%.2fms, p95=%.2fms, p99=%.2fms%n",
                        flinkSnap.getMedian() / 1000.0,
                        flinkSnap.get95thPercentile() / 1000.0,
                        flinkSnap.get99thPercentile() / 1000.0);
                System.out.printf("    E2E:   p50=%dms, p95=%dms, p99=%dms%n",
                        (long) e2eSnap.getMedian(),
                        (long) e2eSnap.get95thPercentile(),
                        (long) e2eSnap.get99thPercentile());
            }

            return event;
        }
    }
}
