package io.github.keemgdeok.kafkaactiveactive.publish;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import io.github.keemgdeok.kafkaactiveactive.internal.EventConstraints;

/**
 * Immutable business event published and consumed through the SDK.
 *
 * <p>Optional custom {@code headers} (such as W3C {@code traceparent} or correlation metadata)
 * round-trip through publish, streaming replication, repair, and consumption. Custom header names
 * must be non-blank UTF-8 strings and must not use the reserved {@code kaa.} prefix
 * (case-insensitive). Custom headers are intentionally excluded from the SHA-256 business identity
 * hash ({@code key} + {@code payload}) to preserve v1/v2 wire compatibility.
 */
public record Event(String eventId, String key, byte[] payload, Map<String, byte[]> headers) {
    public Event(String eventId, String key, byte[] payload) {
        this(eventId, key, payload, Map.of());
    }

    public Event {
        if (eventId == null || eventId.isBlank() || key == null || key.isBlank()) {
            throw new IllegalArgumentException("eventId and key must not be blank");
        }
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(eventId)
                || !StandardCharsets.UTF_8.newEncoder().canEncode(key)) {
            throw new IllegalArgumentException("eventId and key must be valid Unicode");
        }
        payload = Objects.requireNonNull(payload, "payload").clone();
        Objects.requireNonNull(headers, "headers");
        if (headers.isEmpty()) {
            headers = Map.of();
        } else {
            var copy = new LinkedHashMap<String, byte[]>(headers.size());
            for (var entry : headers.entrySet()) {
                String name = entry.getKey();
                byte[] value = entry.getValue();
                validateHeaderName(name);
                Objects.requireNonNull(value, "header value for " + name);
                copy.put(name, value.clone());
            }
            headers = Collections.unmodifiableMap(copy);
        }
    }

    public static void validateHeaderName(String name) {
        if (name == null || name.isBlank() || !StandardCharsets.UTF_8.newEncoder().canEncode(name)) {
            throw new IllegalArgumentException("custom header name must be non-blank valid Unicode");
        }
        if (name.toLowerCase(Locale.ROOT).startsWith("kaa.")) {
            throw new IllegalArgumentException("custom header name must not use reserved 'kaa.' prefix: " + name);
        }
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    @Override
    public Map<String, byte[]> headers() {
        if (headers.isEmpty()) {
            return Map.of();
        }
        var copy = new LinkedHashMap<String, byte[]>(headers.size());
        headers.forEach((name, value) -> copy.put(name, value.clone()));
        return Collections.unmodifiableMap(copy);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Event event) || !eventId.equals(event.eventId)
                || !key.equals(event.key) || !Arrays.equals(payload, event.payload)
                || headers.size() != event.headers.size()) {
            return false;
        }
        for (var entry : headers.entrySet()) {
            byte[] otherValue = event.headers.get(entry.getKey());
            if (otherValue == null || !Arrays.equals(entry.getValue(), otherValue)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        int headerHash = 0;
        for (var entry : headers.entrySet()) {
            headerHash += entry.getKey().hashCode() ^ Arrays.hashCode(entry.getValue());
        }
        return 31 * (31 * Objects.hash(eventId, key) + Arrays.hashCode(payload)) + headerHash;
    }

    public int partition() {
        return partition(EventConstraints.DEFAULT_PARTITION_COUNT);
    }

    public int partition(int partitionCount) {
        return EventConstraints.partition(key.getBytes(StandardCharsets.UTF_8), partitionCount);
    }

    long sizeBytes() {
        long total = (long) eventId.getBytes(StandardCharsets.UTF_8).length
                + key.getBytes(StandardCharsets.UTF_8).length + payload.length;
        for (var entry : headers.entrySet()) {
            total += (long) entry.getKey().getBytes(StandardCharsets.UTF_8).length + entry.getValue().length;
        }
        return total;
    }
}
