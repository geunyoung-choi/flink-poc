package com.example.flink;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * 지연시간 측정을 위한 이벤트 클래스
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class TimestampedEvent {
    private String id;
    private String data;
    private long createdTimeNanos;      // 이벤트 생성 시간 (JVM 내부용)
    private long createdTimeMillis;     // 이벤트 생성 시간 (E2E 측정용, JVM 간 비교 가능)
    private long flinkIngressNanos;     // Flink 진입 시간
    private long processedTimeNanos;    // 처리 완료 시간

    public TimestampedEvent() {}

    public TimestampedEvent(String id, String data) {
        this.id = id;
        this.data = data;
        this.createdTimeNanos = System.nanoTime();
        this.createdTimeMillis = System.currentTimeMillis();
    }

    // Getters and Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getData() { return data; }
    public void setData(String data) { this.data = data; }

    public long getCreatedTimeNanos() { return createdTimeNanos; }
    public void setCreatedTimeNanos(long createdTimeNanos) { this.createdTimeNanos = createdTimeNanos; }

    public long getCreatedTimeMillis() { return createdTimeMillis; }
    public void setCreatedTimeMillis(long createdTimeMillis) { this.createdTimeMillis = createdTimeMillis; }

    public long getFlinkIngressNanos() { return flinkIngressNanos; }
    public void setFlinkIngressNanos(long flinkIngressNanos) { this.flinkIngressNanos = flinkIngressNanos; }

    public long getProcessedTimeNanos() { return processedTimeNanos; }
    public void setProcessedTimeNanos(long processedTimeNanos) { this.processedTimeNanos = processedTimeNanos; }

    /**
     * Flink 내부 처리 시간 (ms)
     */
    public double getFlinkProcessingTimeMs() {
        return (processedTimeNanos - flinkIngressNanos) / 1_000_000.0;
    }

    /**
     * 전체 End-to-End 지연시간 (ms)
     */
    public double getEndToEndLatencyMs() {
        return (processedTimeNanos - createdTimeNanos) / 1_000_000.0;
    }

    @Override
    public String toString() {
        return String.format("Event[id=%s, flinkLatency=%.3fms, e2eLatency=%.3fms]",
                id, getFlinkProcessingTimeMs(), getEndToEndLatencyMs());
    }
}
