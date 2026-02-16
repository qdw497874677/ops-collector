# Redis WAL Auto-Partitioning Guide

## Overview

Redis WAL auto-partitioning enables horizontal scaling of the OpenTelemetry Gateway by automatically distributing WAL partitions across multiple instances. This allows you to scale throughput linearly by adding more Gateway instances without manual data migration.

### Benefits

- **Horizontal Scaling**: Add/remove instances without downtime
- **Automatic Rebalancing**: Partitions are redistributed when instances join or leave
- **Zero Data Migration**: Each instance owns exclusive partitions, no data shuffling
- **Redis Coordination**: Simple heartbeat mechanism for instance discovery
- **Fault Tolerance**: Failed instances trigger automatic partition reassignment

### How It Works

The auto-partitioning system uses Redis as a coordination service:

1. **Instance Registry**: Each Gateway instance registers itself in a Redis Set
2. **Heartbeat**: Instances periodically update their heartbeat timestamp
3. **Partition Assignment**: Each instance is assigned exclusive partitions using consistent hashing
4. **Automatic Rebalancing**: When instances join/leave, partitions are reassigned

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Gateway 1  │     │  Gateway 2  │     │  Gateway 3  │
│  (Active)   │     │  (Active)   │     │  (Active)   │
└──────┬──────┘     └──────┬──────┘     └──────┬──────┘
       │                    │                    │
       │ heartbeat          │ heartbeat          │ heartbeat
       │                    │                    │
       └────────────────────┼────────────────────┘
                            │
                    ┌───────▼────────┐
                    │   Redis Set    │
                    │ wal:instances  │
                    │  - instance-1  │
                    │  - instance-2  │
                    │  - instance-3  │
                    └────────────────┘

Partitions (16 total):
Gateway 1: [0,1,2,3,4]
Gateway 2: [5,6,7,8]
Gateway 3: [9,10,11,12,13,14,15]
```

## Architecture

### Components

**RedisInstanceRegistry** (`infra/wal/redis/RedisInstanceRegistry.java`)
- Manages instance registration in Redis Set
- Tracks heartbeat timestamps
- Detects failed instances (timeout)

**PartitionManager** (`infra/wal/redis/PartitionManager.java`)
- Assigns partitions to instances using consistent hashing
- Rebalances partitions when instances join/leave
- Provides partition ownership queries

**HeartbeatScheduler** (`infra/wal/redis/HeartbeatScheduler.java`)
- Periodic heartbeat updates (default: 5 seconds)
- Configurable timeout (default: 15 seconds)

**RedisWAL** (`infra/wal/RedisWAL.java`)
- Consumes only assigned partitions
- Automatic partition filtering
- Exclusive ownership guarantee

### Data Flow

```
┌──────────────┐
│   OTLP       │
│  Receiver    │
└──────┬───────┘
       │
       ▼
┌──────────────┐
│ RedisWAL     │
│ - Filter by  │◄──── Partition Assignment
│   assigned   │       (PartitionManager)
│   partitions │
└──────┬───────┘
       │
       ▼
┌──────────────┐
│  Processor   │
│    Chain     │
└──────┬───────┘
       │
       ▼
┌──────────────┐
│   Window     │
│   Engine     │
└──────┬───────┘
       │
       ▼
┌──────────────┐
│   Exporter   │
└──────────────┘
```

## Configuration

### Basic Configuration

Enable auto-partitioning in `application.yaml`:

```yaml
gateway:
  wal:
    type: redis
    redis-host: localhost
    redis-port: 6379
    key-prefix: "wal:partition:"
    partition-count: 16
    auto-partitioning: true
    instance-id: ${HOSTNAME}  # Auto-detect from environment
    instance-set-key: "wal:instances"
    heartbeat-interval-seconds: 5
    heartbeat-timeout-seconds: 15
```

### Configuration Properties

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `gateway.wal.auto-partitioning` | boolean | false | Enable auto-partitioning |
| `gateway.wal.instance-id` | String | ${HOSTNAME} | Unique instance identifier |
| `gateway.wal.instance-set-key` | String | "wal:instances" | Redis Set key for instances |
| `gateway.wal.heartbeat-interval-seconds` | int | 5 | Heartbeat update interval |
| `gateway.wal.heartbeat-timeout-seconds` | int | 15 | Instance failure timeout |
| `gateway.wal.partition-count` | int | 16 | Total number of partitions |

### Instance ID Strategy

The `instance-id` must be unique per Gateway instance. Common strategies:

**Environment-based** (recommended):
```yaml
instance-id: ${HOSTNAME}           # Docker hostname
instance-id: ${HOSTNAME}           # Kubernetes pod name
instance-id: ${POD_NAME}           # Custom env var
```

**UUID-based**:
```yaml
instance-id: ${random.uuid}        # Random UUID (not recommended for restarts)
```

**Manual**:
```yaml
instance-id: "gateway-prod-1"      # Static ID
```

## Deployment Scenarios

### Single Instance (Development/Testing)

For local development, auto-partitioning works but all partitions are assigned to one instance:

```yaml
gateway:
  wal:
    type: redis
    auto-partitioning: true
    partition-count: 16
    instance-id: "dev-instance"
```

**Verification**:
```bash
# Check registered instances
redis-cli SMEMBERS wal:instances

# Check partition assignment
redis-cli GET wal:partition:assignment

# Check heartbeats
redis-cli ZRANGE wal:instances:heartbeat -inf +inf WITHSCORES
```

### Multiple Instances (Production)

Run multiple Gateway instances with unique IDs:

**Docker Compose**:
```yaml
version: '3.8'
services:
  gateway-0:
    image: otel-gateway:1.0.0
    environment:
      - GATEWAY_WAL_INSTANCE_ID=gateway-0
      - GATEWAY_WAL_AUTO_PARTITIONING=true
      - GATEWAY_WAL_REDIS_HOST=redis
    ports:
      - "4317:4317"
      - "4318:4318"

  gateway-1:
    image: otel-gateway:1.0.0
    environment:
      - GATEWAY_WAL_INSTANCE_ID=gateway-1
      - GATEWAY_WAL_AUTO_PARTITIONING=true
      - GATEWAY_WAL_REDIS_HOST=redis
    ports:
      - "5317:4317"
      - "5318:4318"

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
```

**Kubernetes StatefulSet**:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: otel-gateway
spec:
  serviceName: otel-gateway
  replicas: 3
  template:
    spec:
      containers:
      - name: gateway
        image: otel-gateway:1.0.0
        env:
        - name: GATEWAY_WAL_INSTANCE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: GATEWAY_WAL_AUTO_PARTITIONING
          value: "true"
        - name: GATEWAY_WAL_REDIS_HOST
          value: "redis"
        ports:
        - containerPort: 4317
        - containerPort: 4318
```

**Verification**:
```bash
# Check registered instances
redis-cli SMEMBERS wal:instances
# Output: 1) "gateway-0" 2) "gateway-1" 3) "gateway-2"

# Check partition distribution (example)
redis-cli GET wal:partition:0
# Output: {"owner":"gateway-0","partitionId":0,...}
```

### Scaling Out (Adding Instances)

When you add a new instance, partitions are automatically reassigned:

1. **Start new instance**:
```bash
java -jar gateway.jar \
  --gateway.wal.instance-id=gateway-3 \
  --gateway.wal.auto-partitioning=true
```

2. **Automatic rebalancing**:
   - New instance registers in Redis Set
   - PartitionManager detects new instance
   - Partitions are reassigned using consistent hashing
   - Old instances release partitions to new instance

3. **Graceful transition**:
   - Old instances finish processing current records
   - New instance starts consuming assigned partitions
   - No data loss or duplication

**Monitoring rebalancing**:
```bash
# Watch partition assignment changes
redis-cli MONITOR | grep "wal:partition"

# Check instance count
redis-cli SCARD wal:instances

# View partition owners
for i in {0..15}; do
  redis-cli GET "wal:partition:$i" | jq '.owner'
done
```

### Scaling In (Removing Instances)

When an instance stops or fails:

1. **Instance failure detected**:
   - Heartbeat timeout (default: 15 seconds)
   - RedisInstanceRegistry removes instance from active set

2. **Automatic reassignment**:
   - PartitionManager detects missing instance
   - Partitions reassigned to remaining instances
   - New instances start consuming reassigned partitions

3. **Graceful shutdown** (recommended):
```bash
# Send SIGTERM for graceful shutdown
kill -TERM <pid>

# Instance unregisters from Redis Set
# Partitions released and reassigned
```

**Monitoring failover**:
```bash
# Check active instances
redis-cli SMEMBERS wal:instances

# Check heartbeat freshness
redis-cli ZRANGEBYSCORE wal:instances:heartbeat -inf +inf WITHSCORES

# Check if any partitions are unassigned
redis-cli --scan --pattern "wal:partition:*" | xargs -I {} redis-cli GET {} | jq 'select(.owner == null)'
```

## Troubleshooting

### Instance Not Appearing in Redis Set

**Symptoms**:
```bash
redis-cli SMEMBERS wal:instances
# Output: (empty)
```

**Causes**:
1. Redis connection failed
2. `auto-partitioning` not enabled
3. Instance ID conflict

**Solutions**:
```bash
# Check Redis connectivity
redis-cli PING

# Verify configuration
grep -A 10 "gateway.wal" application.yaml

# Check logs for registration errors
kubectl logs -f statefulset/otel-gateway-0 | grep "InstanceRegistry"

# Ensure unique instance IDs
export GATEWAY_WAL_INSTANCE_ID=$(hostname)
java -jar gateway.jar
```

### Partitions Not Distributed Evenly

**Symptoms**:
```bash
# Instance 1 has 12 partitions, Instance 2 has 4
```

**Causes**:
1. Instance IDs not sorted (affects hashing)
2. Partition count not divisible by instance count
3. Inconsistent hashing algorithm

**Solutions**:
```bash
# Check partition distribution
for i in {0..15}; do
  owner=$(redis-cli GET "wal:partition:$i" | jq -r '.owner')
  echo "Partition $i: $owner"
done | sort | uniq -c

# Adjust partition count to be multiple of instance count
# partition-count = instance-count * N
partition-count: 16  # For 2-4 instances
partition-count: 32  # For 5-8 instances
```

### Heartbeat Failures

**Symptoms**:
```bash
# Instance marked as failed, partitions reassigned
```

**Causes**:
1. Network latency to Redis
2. Redis CPU/memory pressure
3. Heartbeat interval too short

**Solutions**:
```yaml
# Increase heartbeat interval
gateway:
  wal:
    heartbeat-interval-seconds: 10  # Default: 5
    heartbeat-timeout-seconds: 30   # Default: 15

# Monitor Redis performance
redis-cli INFO stats | grep instantaneous_ops_per_sec

# Check network latency
redis-cli --latency
```

### Connection Issues

**Symptoms**:
```bash
# Unable to connect to Redis
redis.exceptions.ConnectionError: Error connecting to Redis
```

**Solutions**:
```bash
# Test Redis connectivity
redis-cli -h <redis-host> -p 6379 PING

# Check firewall rules
sudo ufw status
sudo iptables -L -n | grep 6379

# Verify Redis is running
systemctl status redis
docker ps | grep redis

# Check connection pool settings
gateway:
  wal:
    redis-host: localhost
    redis-port: 6379
    connection-pool-size: 10
    connection-timeout-millis: 5000
```

### Partitions Not Consumed

**Symptoms**:
```bash
# Partitions assigned but no records consumed
```

**Solutions**:
```bash
# Check partition assignment
redis-cli GET wal:partition:0

# Verify WAL is consuming assigned partitions
# Check logs
grep "Assigned partitions" /var/log/gateway.log

# Manual partition check
redis-cli LRANGE "wal:partition:0" 0 10

# Check instance ID matches
export HOSTNAME=$(hostname)
echo "Instance ID: $HOSTNAME"
```

## Best Practices

### Partition Count

**Rule**: `partition-count >= instance-count * 2`

**Examples**:
```yaml
# 2 instances: 4-8 partitions
partition-count: 8

# 4 instances: 8-16 partitions
partition-count: 16

# 8 instances: 16-32 partitions
partition-count: 32

# 16+ instances: 32-64 partitions
partition-count: 64
```

**Why**:
- Ensures even distribution
- Allows headroom for scaling
- Prevents hotspots

### Instance ID Uniqueness

**DO**:
```yaml
# Kubernetes pod name
instance-id: ${POD_NAME}

# Docker hostname
instance-id: ${HOSTNAME}

# Environment variable
instance-id: ${GATEWAY_INSTANCE_ID}
```

**DON'T**:
```yaml
# Hardcoded (conflicts!)
instance-id: "gateway-1"

# Random (changes on restart)
instance-id: ${random.uuid}

# Same across instances
instance-id: "otel-gateway"
```

### Redis Monitoring

**Key metrics to monitor**:
```bash
# Memory usage
redis-cli INFO memory | grep used_memory_human

# Connection count
redis-cli INFO clients | grep connected_clients

# Operations per second
redis-cli INFO stats | grep instantaneous_ops_per_sec

# Key count
redis-cli DBSIZE
```

**Redis persistence**:
```yaml
# Enable AOF for durability
appendonly yes
appendfsync everysec

# Or RDB for snapshots
save 900 1
save 300 10
save 60 10000
```

### High Availability

**Redis Sentinel**:
```yaml
gateway:
  wal:
    redis-host: redis-sentinel
    redis-port: 26379
    redis-master: mymaster
```

**Redis Cluster**:
```yaml
gateway:
  wal:
    redis-cluster:
      nodes:
        - redis-1:6379
        - redis-2:6379
        - redis-3:6379
```

### Production Checklist

- [ ] Partition count >= instance count * 2
- [ ] Unique instance ID per instance
- [ ] Redis persistence enabled (AOF/RDB)
- [ ] Redis monitoring configured
- [ ] Heartbeat timeout > heartbeat interval * 2
- [ ] Redis connection pool configured
- [ ] Graceful shutdown tested
- [ ] Failover tested

## Migration from Manual Partitioning

If you're currently using manual partition assignment:

**Before**:
```yaml
gateway:
  wal:
    type: redis
    partition-ids: [0,1,2,3]  # Manual assignment
```

**After**:
```yaml
gateway:
  wal:
    type: redis
    auto-partitioning: true    # Enable auto-partitioning
    partition-count: 16
    instance-id: ${HOSTNAME}
```

**Migration Steps**:
1. Enable `auto-partitioning` on all instances
2. Remove `partition-ids` from configuration
3. Restart instances one by one
4. Verify partition distribution in Redis
5. Remove manual partitioning code

## FAQ

**Q: Can I mix manual and auto-partitioning?**

A: No. When `auto-partitioning=true`, manual `partition-ids` are ignored.

**Q: What happens if Redis goes down?**

A: Instances continue processing but heartbeats fail. On Redis recovery, instances re-register and partitions are reassigned.

**Q: How long does failover take?**

A: Default is 15 seconds (heartbeat timeout). Adjust `heartbeat-timeout-seconds` for faster/slower failover.

**Q: Can I change partition count dynamically?**

A: No. Changing `partition-count` requires restarting all instances.

**Q: How do I monitor partition distribution?**

A: Use Redis CLI or monitoring tools:
```bash
redis-cli --scan --pattern "wal:partition:*" | \
  xargs -I {} redis-cli GET {} | \
  jq -r '.owner' | \
  sort | uniq -c
```

## References

- **Architecture**: [docs/wal-aggregation-architecture-analysis.md](wal-aggregation-architecture-analysis.md)
- **WAL Replay**: [docs/wal-replay-architecture.md](wal-replay-architecture.md)
- **COLA Design**: [docs/cola-layering-wal-design.md](cola-layering-wal-design.md)
- **Main README**: [../README.md](../README.md)

## Production Readiness Checklist

### Configuration Validation
- [ ] `instance-id` is explicitly configured (unique per instance)
- [ ] `partition-count` >= expected instance count
- [ ] Redis persistence enabled (AOF or RDB)
- [ ] Redis TLS configured for production
- [ ] Connection pool sized appropriately (maxTotal >= expected concurrent ops)

### Monitoring Setup
- [ ] Micrometer metrics configured and exported
- [ ] Dashboard created for `wal.partition.count`
- [ ] Alert configured for `wal.heartbeat.failure`
- [ ] Alert configured for circuit breaker state changes
- [ ] Health check endpoint integrated with monitoring system

### Known Limitations
- **Position-based reading**: Not supported with Redis Lists (returns empty list)
- **Implicit acknowledgment**: Records consumed immediately with RPOP
- **Fixed partition count**: Requires restart to change (16 partitions by default)
- **Single Redis dependency**: Requires Redis HA for production

### Upgrade Notes
- Current implementation: **Production Ready** (after hardening)
- Recommended for: Staging and Production environments

---

**Version**: 1.0.0
**Last Updated**: 2026-02-16
