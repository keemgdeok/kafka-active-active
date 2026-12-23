# Dual-Host Independent Failure Domain Verification Runbook

This runbook reproduces end-to-end verification of `kafka-active-active` across **two physically independent hosts/disks** (Host A and Host B) driven from an external load/oracle host (Host C) with no shared storage and no third Kafka voter.

## 1. Topology

- **Host A (`10.0.1.10`)**: Single-node Kafka 4.3.2 (`RF=1`), independent disk, `CLUSTER_ID=QaH9lFnjS0m1L8o7Yp3Wbg`, port `19092`.
- **Host B (`10.0.2.10`)**: Single-node Kafka 4.3.2 (`RF=1`), independent disk, `CLUSTER_ID=PbK8mGojT1n2M9p8Zq4Xch`, port `29092`.
- **Host C (Oracle / Load Runner)**: JDK 21 checkout of this repository, network access to `10.0.1.10:19092` and `10.0.2.10:29092`.

## 2. Start Independent Brokers

On **Host A**:
```bash
CLUSTER_ID=QaH9lFnjS0m1L8o7Yp3Wbg \
ADVERTISED_HOST=10.0.1.10 \
PORT=19092 \
docker compose -p kaa-host-a -f infra/dual-host/compose-broker.yaml up -d --wait
```

On **Host B**:
```bash
CLUSTER_ID=PbK8mGojT1n2M9p8Zq4Xch \
ADVERTISED_HOST=10.0.2.10 \
PORT=29092 \
docker compose -p kaa-host-b -f infra/dual-host/compose-broker.yaml up -d --wait
```

## 3. Healthy Baseline Verification (4 Partitions)

From **Host C**:
```bash
scripts/verify-dual-host.sh 10.0.1.10:19092 10.0.2.10:29092 4 500 healthy 0
```

Expected invariants in `build/reports/dual-host/<timestamp>/events.jsonl`:
- `environment`: distinct `cluster_a` and `cluster_b` IDs.
- `success`: `accepted_events == 500`, `handler_calls == 500`, `completed_redeliveries == 0`, `audit_a_unique == 500`, `audit_b_unique == 500`, `publish_degraded == 0`.

## 4. Fault Scenarios (`interactive-fault` Mode)

Start the interactive harness from **Host C**:
```bash
scripts/verify-dual-host.sh 10.0.1.10:19092 10.0.2.10:29092 4 400 interactive-fault 0
```

When prompted `>>> INJECT FAULT NOW on Host A`, execute one of the three independent failure-domain faults below, then press `ENTER` to publish and consume the outage batch on surviving Host B, recover Host A, and press `ENTER` to run `GroupTransition` (repair + completion sync + target replay) and `EventAudit` on both hosts.

### Scenario A: Host Reboot (Crash + Disk Persistence)
1. On **Host A**: `sudo reboot` (or hard-stop the VM).
2. On **Host C**: press `ENTER` — outage batch lands on Host B (`ACCEPTED_DEGRADED` / `LOCAL_ONLY`).
3. Wait for **Host A** to come back online (`docker compose ... up -d --wait`).
4. On **Host C**: press `ENTER` — verifies convergence, 0 missing events, 0 completed redeliveries.

### Scenario B: Network Partition (`iptables` / `tc`)
Docker diverts published-port traffic before the `INPUT` chain, so the rule must go in `DOCKER-USER` and match the original port. This requires Docker's iptables backend; its nftables backend has no `DOCKER-USER` chain.

1. On **Host A**: block traffic from Host C / Host B to published port `19092`:
   ```bash
   sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 19092 -j DROP
   ```
   *(Optional WAN latency simulation before the partition: `sudo tc qdisc add dev eth0 root netem delay 25ms 5ms`)*
2. On **Host C**: press `ENTER` — Host B continues accepting all 4 partitions and committing `LOCAL_ONLY`. The harness fails if no outage publish was degraded, because the fault did not take effect.
3. On **Host A**: remove the firewall drop rule:
   ```bash
   sudo iptables -D DOCKER-USER -p tcp -m conntrack --ctorigdstport 19092 -j DROP
   ```
4. On **Host C**: press `ENTER` — verifies full replication/repair convergence and 0 completed redeliveries on switch.

### Scenario C: Total Disk / Volume Loss and Storage Recreation
1. On **Host A**: destroy the broker and its persistent volume:
   ```bash
   docker compose -p kaa-host-a -f infra/dual-host/compose-broker.yaml down --volumes
   ```
2. On **Host C**: press `ENTER` — surviving Host B accepts and completes the outage batch.
3. On **Host A**: bring up a fresh broker with a **new `CLUSTER_ID`** and recreate the topic name printed in the `environment` JSONL line (same 4 partitions, `RF=1`, `retention.ms=-1`, `retention.bytes=-1`, `cleanup.policy=delete`):
   ```bash
   CLUSTER_ID=RcK8mGojT1n2M9p8Zq4Xch ADVERTISED_HOST=10.0.1.10 PORT=19092 \
     docker compose -p kaa-host-a -f infra/dual-host/compose-broker.yaml up -d --wait
   docker exec kaa-host-a-kafka-1 /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:19092 --create --topic <topic-from-jsonl> \
     --partitions 4 --replication-factor 1 \
     --config retention.ms=-1 --config retention.bytes=-1 --config cleanup.policy=delete
   ```
4. On **Host C**: press `ENTER` — `GroupTransition.prepare()` repairs all business events and completion history onto the fresh Host A, and `EventAudit` confirms 100% recovery with 0 completed redeliveries.
