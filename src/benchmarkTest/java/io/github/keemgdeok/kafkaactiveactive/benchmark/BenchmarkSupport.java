package io.github.keemgdeok.kafkaactiveactive.benchmark;

import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class BenchmarkSupport {
    private BenchmarkSupport() {}

    static Map<String, Object> environmentFields() {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("java_version", System.getProperty("java.version", "unknown"));
        fields.put("os", System.getProperty("os.name", "unknown") + " " + System.getProperty("os.arch", "unknown"));
        fields.put("cpus", Runtime.getRuntime().availableProcessors());
        fields.put("max_heap_mib", Runtime.getRuntime().maxMemory() / (1024L * 1024L));
        fields.put("kafka_clients", org.apache.kafka.common.utils.AppInfoParser.getVersion());
        String commit = System.getProperty("kaa.benchmark.commit", "");
        if (!commit.isBlank()) {
            fields.put("commit", commit);
        }
        return fields;
    }

    static long settledUsedHeapBytes() {
        for (int i = 0; i < 3; i++) {
            System.gc();
            try {
                Thread.sleep(50);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    static int liveThreadCount() {
        return ManagementFactory.getThreadMXBean().getThreadCount();
    }

    static long openFileDescriptors() {
        OperatingSystemMXBean os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.UnixOperatingSystemMXBean unix) {
            return unix.getOpenFileDescriptorCount();
        }
        return -1L;
    }

    static double percentileMs(List<Long> nanos, double quantile) {
        if (nanos.isEmpty()) {
            return 0.0;
        }
        var sorted = new ArrayList<>(nanos);
        Collections.sort(sorted);
        int index = Math.max(0, Math.min(sorted.size() - 1, (int) Math.ceil(sorted.size() * quantile) - 1));
        return Math.round((sorted.get(index) / 1_000_000.0) * 100.0) / 100.0;
    }

    static int intProperty(String name, int defaultValue) {
        String raw = System.getProperty(name);
        return (raw == null || raw.isBlank()) ? defaultValue : Integer.parseInt(raw.trim());
    }

    static long longProperty(String name, long defaultValue) {
        String raw = System.getProperty(name);
        return (raw == null || raw.isBlank()) ? defaultValue : Long.parseLong(raw.trim());
    }

    static List<Integer> intListProperty(String name, List<Integer> defaultValues) {
        String raw = System.getProperty(name);
        if (raw == null || raw.isBlank()) {
            return defaultValues;
        }
        var parsed = new ArrayList<Integer>();
        for (String part : raw.split(",")) {
            if (!part.isBlank()) {
                parsed.add(Integer.parseInt(part.trim()));
            }
        }
        return parsed.isEmpty() ? defaultValues : List.copyOf(parsed);
    }
}
