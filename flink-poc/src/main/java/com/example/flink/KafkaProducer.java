package com.example.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.UUID;

/**
 * Kafka 테스트용 Producer
 *
 * 실행: ./gradlew run -PmainClass=com.example.flink.KafkaProducer
 */
public class KafkaProducer {

    private static final String BOOTSTRAP_SERVERS = getEnv("BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String TOPIC = getEnv("INPUT_TOPIC", "flink-input");
    private static final int EVENTS_PER_SECOND = Integer.parseInt(getEnv("EVENTS_PER_SECOND", "1000"));
    private static final int DURATION_SECONDS = Integer.parseInt(getEnv("DURATION_SECONDS", "30"));

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Starting Kafka Producer");
        System.out.println("   Topic: " + TOPIC);
        System.out.println("   Rate: " + EVENTS_PER_SECOND + " events/sec");
        System.out.println("   Duration: " + DURATION_SECONDS + " seconds");
        System.out.println();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        ObjectMapper mapper = new ObjectMapper();

        try (org.apache.kafka.clients.producer.KafkaProducer<String, String> producer =
                     new org.apache.kafka.clients.producer.KafkaProducer<>(props)) {

            long intervalNanos = 1_000_000_000L / EVENTS_PER_SECOND;
            long endTime = System.currentTimeMillis() + (DURATION_SECONDS * 1000L);
            long eventCount = 0;

            System.out.println("Sending events...");

            while (System.currentTimeMillis() < endTime) {
                long startNano = System.nanoTime();

                TimestampedEvent event = new TimestampedEvent(
                        UUID.randomUUID().toString().substring(0, 8),
                        "payload-" + eventCount++
                );

                String json = mapper.writeValueAsString(event);
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, event.getId(), json);
                producer.send(record);

                // Rate limiting
                long elapsed = System.nanoTime() - startNano;
                long sleepNanos = intervalNanos - elapsed;
                if (sleepNanos > 0) {
                    Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
                }

                if (eventCount % 5000 == 0) {
                    System.out.printf("  Sent: %d events%n", eventCount);
                }
            }

            producer.flush();
            System.out.println("\nCompleted! Total events sent: " + eventCount);
        }
    }
}
