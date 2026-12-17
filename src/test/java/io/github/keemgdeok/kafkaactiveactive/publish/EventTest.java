package io.github.keemgdeok.kafkaactiveactive.publish;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class EventTest {
    @Test
    void payloadIsDefensivelyCopiedOnInputAndOutput() {
        byte[] bytes = {1, 2};
        Event event = new Event("id", "key", bytes);
        bytes[0] = 9;
        event.payload()[1] = 9;
        assertArrayEquals(new byte[] {1, 2}, event.payload());
        assertEquals(new Event("id", "key", new byte[] {1, 2}), event);
        assertEquals(new Event("id", "key", new byte[] {1, 2}).hashCode(), event.hashCode());
    }

    @Test
    void murmur2PartitionMatchesKnownKafkaVectorsIncludingUtf8() {
        assertEquals(0, new Event("id", "kafka", new byte[0]).partition());
        assertEquals(1, new Event("id", "hello", new byte[0]).partition());
        assertEquals(1, new Event("id", "한글", new byte[0]).partition());
    }

    @Test
    void evenPartitionCountsPreserveClusterParityAndRejectInvalidCounts() {
        for (int count : new int[] {2, 4, 6, 8, 16, 256}) {
            for (int i = 0; i < 64; i++) {
                var event = new Event("id-" + i, "key-" + i, new byte[] {1});
                int p = event.partition(count);
                assertEquals(event.partition(), p % 2, "preferred cluster parity must be invariant across 2K");
            }
        }
        var sample = new Event("id", "kafka", new byte[0]);
        for (int invalid : new int[] {-2, 0, 1, 3, 5, 255, 258}) {
            assertThrows(IllegalArgumentException.class, () -> sample.partition(invalid));
        }
    }

    @Test
    void rejectsInvalidIdentityAndUnboundedConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new Event("", "key", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new Event("id", " ", new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new Event("id\uD800", "key", new byte[0]));
        assertThrows(NullPointerException.class, () -> new Event("id", "key", null));
        assertThrows(IllegalArgumentException.class, () -> new PublishConfig(
                "events", Duration.ZERO, 1, 1, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> new PublishConfig(
                "events", Duration.ofSeconds(1), 0, 1, Duration.ofSeconds(1)));
    }

    @Test
    void customHeadersAreDefensivelyCopiedAndRejectReservedKaaPrefix() {
        byte[] traceValue = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var inputHeaders = new java.util.HashMap<String, byte[]>();
        inputHeaders.put("traceparent", traceValue);
        Event event = new Event("evt-h1", "kafka", new byte[] {1, 2}, inputHeaders);

        // Mutating caller map or byte arrays must not affect Event.
        traceValue[0] = '9';
        inputHeaders.put("extra", new byte[] {3});
        event.headers().get("traceparent")[1] = '9';
        assertThrows(UnsupportedOperationException.class, () -> event.headers().put("mut", new byte[] {1}));

        Event expected = new Event("evt-h1", "kafka", new byte[] {1, 2},
                java.util.Map.of("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        assertEquals(expected, event);
        assertEquals(expected.hashCode(), event.hashCode());

        // Reserved kaa.* prefix (case-insensitive) and invalid names/values are rejected.
        for (String forbidden : java.util.List.of("kaa.event.id", "kaa.custom", "KAA.format", "Kaa.Trace", "", "  ")) {
            assertThrows(IllegalArgumentException.class,
                    () -> new Event("evt", "kafka", new byte[] {1}, java.util.Map.of(forbidden, new byte[] {1})));
        }
        assertThrows(NullPointerException.class, () -> new Event("evt", "kafka", new byte[] {1}, null));
        var nullValue = new java.util.HashMap<String, byte[]>();
        nullValue.put("x-null", null);
        assertThrows(NullPointerException.class, () -> new Event("evt", "kafka", new byte[] {1}, nullValue));
    }
}
