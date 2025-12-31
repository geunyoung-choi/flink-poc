package com.example.flink;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import java.io.Serializable;

/**
 * 지연시간 통계 수집 및 분석
 */
public class LatencyStatistics implements Serializable {
    private static final long serialVersionUID = 1L;
    private final List<Double> flinkLatencies = Collections.synchronizedList(new ArrayList<>());
    private final List<Double> e2eLatencies = Collections.synchronizedList(new ArrayList<>());
    private final AtomicLong count = new AtomicLong(0);
    private final AtomicLong under15msCount = new AtomicLong(0);

    public void record(TimestampedEvent event) {
        double flinkLatency = event.getFlinkProcessingTimeMs();
        double e2eLatency = event.getEndToEndLatencyMs();
        
        flinkLatencies.add(flinkLatency);
        e2eLatencies.add(e2eLatency);
        count.incrementAndGet();
        
        if (flinkLatency < 15.0) {
            under15msCount.incrementAndGet();
        }
    }

    public void printStatistics() {
        if (flinkLatencies.isEmpty()) {
            System.out.println("No data collected yet.");
            return;
        }

        List<Double> sortedFlink = new ArrayList<>(flinkLatencies);
        List<Double> sortedE2E = new ArrayList<>(e2eLatencies);
        Collections.sort(sortedFlink);
        Collections.sort(sortedE2E);

        System.out.println("\n" + "=".repeat(60));
        System.out.println("📊 LATENCY STATISTICS");
        System.out.println("=".repeat(60));
        System.out.printf("Total Events: %d%n", count.get());
        System.out.println();
        
        // Flink 내부 처리 시간
        System.out.println("🔹 Flink Processing Time (내부 처리):");
        System.out.printf("   Min:    %.3f ms%n", sortedFlink.get(0));
        System.out.printf("   P50:    %.3f ms%n", percentile(sortedFlink, 50));
        System.out.printf("   P90:    %.3f ms%n", percentile(sortedFlink, 90));
        System.out.printf("   P95:    %.3f ms%n", percentile(sortedFlink, 95));
        System.out.printf("   P99:    %.3f ms%n", percentile(sortedFlink, 99));
        System.out.printf("   Max:    %.3f ms%n", sortedFlink.get(sortedFlink.size() - 1));
        System.out.printf("   Avg:    %.3f ms%n", average(sortedFlink));
        System.out.println();

        // End-to-End 지연시간
        System.out.println("🔹 End-to-End Latency (전체 지연):");
        System.out.printf("   Min:    %.3f ms%n", sortedE2E.get(0));
        System.out.printf("   P50:    %.3f ms%n", percentile(sortedE2E, 50));
        System.out.printf("   P90:    %.3f ms%n", percentile(sortedE2E, 90));
        System.out.printf("   P95:    %.3f ms%n", percentile(sortedE2E, 95));
        System.out.printf("   P99:    %.3f ms%n", percentile(sortedE2E, 99));
        System.out.printf("   Max:    %.3f ms%n", sortedE2E.get(sortedE2E.size() - 1));
        System.out.printf("   Avg:    %.3f ms%n", average(sortedE2E));
        System.out.println();

        // SLA 준수율
        double slaCompliance = (under15msCount.get() * 100.0) / count.get();
        System.out.println("🎯 15ms SLA Compliance:");
        System.out.printf("   Under 15ms: %d / %d (%.2f%%)%n", 
                under15msCount.get(), count.get(), slaCompliance);
        
        if (slaCompliance >= 99.0) {
            System.out.println("   ✅ SLA 달성 가능!");
        } else if (slaCompliance >= 95.0) {
            System.out.println("   ⚠️ 튜닝 필요");
        } else {
            System.out.println("   ❌ 추가 최적화 필요");
        }
        
        System.out.println("=".repeat(60));
    }

    private double percentile(List<Double> sortedList, int percentile) {
        int index = (int) Math.ceil(percentile / 100.0 * sortedList.size()) - 1;
        return sortedList.get(Math.max(0, index));
    }

    private double average(List<Double> list) {
        return list.stream().mapToDouble(Double::doubleValue).average().orElse(0);
    }
}
