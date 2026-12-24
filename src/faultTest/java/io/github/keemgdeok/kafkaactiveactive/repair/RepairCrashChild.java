package io.github.keemgdeok.kafkaactiveactive.repair;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import io.github.keemgdeok.kafkaactiveactive.replication.RetentionMode;
import io.github.keemgdeok.kafkaactiveactive.support.CrashProcess;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public final class RepairCrashChild {
    private RepairCrashChild() {}
    public static void main(String[] args) {
        boolean crashAfterWatermarkA = args.length >= 4 && "FINITE_AFTER_WATERMARK_A".equals(args[3]);
        var config = crashAfterWatermarkA
                ? RepairConfig.defaults(args[0]).withRetentionMode(RetentionMode.FINITE_WINDOW)
                : RepairConfig.defaults(args[0]);
        try (var repair = new RepairService(config,
                deadline -> crashAfterWatermarkA
                        ? afterWatermarkWrite(new KafkaRepairLog(config, Map.of("bootstrap.servers", args[1]), deadline))
                        : new KafkaRepairLog(config, Map.of("bootstrap.servers", args[1]), deadline),
                deadline -> crashAfterWatermarkA
                        ? new KafkaRepairLog(config, Map.of("bootstrap.servers", args[2]), deadline)
                        : afterAck(new KafkaRepairLog(config, Map.of("bootstrap.servers", args[2]), deadline)),
                System::nanoTime)) {
            repair.runOnce();
            throw new AssertionError("repair did not hit expected crash point");
        }
    }
    private static RepairLog afterWatermarkWrite(RepairLog delegate) {
        return new RepairLog() {
            @Override public RepairReport.LogBoundary capture() { return delegate.capture(); }
            @Override public void scan(RepairReport.LogBoundary boundary, Map<Integer, Long> from,
                                       Consumer<ConsumerRecord<byte[], byte[]>> visitor) { delegate.scan(boundary, from, visitor); }
            @Override public void append(ConsumerRecord<byte[], byte[]> record) { delegate.append(record); }
            @Override public void appendBatch(List<ConsumerRecord<byte[], byte[]>> records,
                                              Consumer<ConsumerRecord<byte[], byte[]>> onAcked) {
                delegate.appendBatch(records, onAcked);
            }
            @Override public Map<Integer, RepairWatermark> readWatermarks(RepairReport.LogBoundary local,
                                                                          RepairReport.LogBoundary peer) {
                return delegate.readWatermarks(local, peer);
            }
            @Override public java.util.Set<Integer> truncated(
                    Map<Integer, org.apache.kafka.clients.consumer.OffsetAndMetadata> verified) {
                return delegate.truncated(verified);
            }
            @Override public void writeWatermarks(List<RepairWatermark> watermarks) {
                delegate.writeWatermarks(watermarks);
                CrashProcess.halt("FINITE_AFTER_WATERMARK_A");
            }
            @Override public void close() { delegate.close(); }
        };
    }
    private static RepairLog afterAck(RepairLog delegate) {
        return new RepairLog() {
            @Override public RepairReport.LogBoundary capture() { return delegate.capture(); }
            @Override public void scan(RepairReport.LogBoundary boundary, Map<Integer, Long> from,
                                       Consumer<ConsumerRecord<byte[], byte[]>> visitor) { delegate.scan(boundary, from, visitor); }
            @Override public void append(ConsumerRecord<byte[], byte[]> record) {
                delegate.append(record);
                CrashProcess.halt("REPAIR_TARGET_ACK");
            }
            @Override public void close() { delegate.close(); }
        };
    }
}
