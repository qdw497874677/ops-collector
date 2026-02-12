# RedisWAL Implementation

## Overview
Redis-based Write-Ahead Log (WAL) implementation using Lettuce async client.

## Files
- **Main**: `src/main/java/com/otel/gateway/infra/wal/RedisWAL.java`
- **Tests**: 
  - `src/test/java/com/otel/gateway/infra/wal/RedisWALTest.java` (Unit tests)
  - `src/test/java/com/otel/gateway/infra/wal/RedisWALIntegrationTest.java` (Integration tests)

## Implementation Details

### Architecture
- Uses Lettuce 6.3.2 async client
- All operations return CompletableFuture
- Custom StringByteArrayCodec for String keys with byte[] values
- Thread-safe size tracking using AtomicLong

### Key Features

#### 1. Append
- RPUSH to Redis list
- Memory limit check before append (90% threshold)
- Throws WALFullException when full
- Tracks memory usage in AtomicLong

#### 2. Read
- LRANGE to fetch records
- Returns List<Record> with Position
- Supports limit parameter

#### 3. Ack (Acknowledge)
- LTRIM to remove acknowledged records
- Calculates and decrements tracked size
- Frees memory after ack

#### 4. Save/Load State
- SET/GET for state persistence
- Supports null values (deletes state)

#### 5. Health Check
- PING Redis server
- Checks memory usage against 90% threshold
- Returns HealthStatus with details

#### 6. Connection Management
- Lazy connection in constructor
- Proper shutdown in close()
- Connection validation via ensureOpen()

## Testing

### Unit Tests (RedisWALTest)
Tests that don't require Redis:
- Constructor validation
- Invalid parameters
- Key generation

Run: `mvn test -Dtest=RedisWALTest`

### Integration Tests (RedisWALIntegrationTest)
Full integration tests with Testcontainers Redis:
- All IWAL methods
- Error scenarios
- Concurrent operations
- Memory limit enforcement

Run: `mvn test -Dtest=RedisWALIntegrationTest`

Note: Requires Docker daemon for Testcontainers

## Usage Example

```java
// Create RedisWAL
RedisWAL wal = new RedisWAL("localhost", 6379, "myapp:wal", 1024 * 1024);

try {
    // Append data
    Position pos = wal.append("my data".getBytes()).get();
    
    // Read records
    List<Record> records = wal.read(pos, 10).get();
    
    // Acknowledge processing
    wal.ack(pos).get();
    
    // Check health
    HealthStatus status = wal.health().get();
    if (!status.isHealthy()) {
        // Handle unhealthy state
    }
    
    // Save checkpoint
    wal.saveState("checkpoint", checkpointData).get();
    
} finally {
    wal.close().get();
}
```

## Verification Checklist

- [x] Lettuce and Testcontainers dependencies added
- [x] All 8 IWAL methods implemented
- [x] Redis operations are async (using CompletableFuture)
- [x] Memory limit checked before append
- [x] WALFullException thrown when full
- [x] Health check uses PING + size check
- [x] Connection errors handled gracefully
- [x] Unit tests with basic validation
- [x] Integration tests with Testcontainers
- [x] Code compiles successfully
- [x] MemoryWAL tests still pass

## Dependencies

```xml
<dependency>
    <groupId>io.lettuce</groupId>
    <artifactId>lettuce-core</artifactId>
    <version>6.3.2.RELEASE</version>
</dependency>

<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers</artifactId>
    <version>1.20.3</version>
    <scope>test</scope>
</dependency>

<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>junit-jupiter</artifactId>
    <version>1.20.3</version>
    <scope>test</scope>
</dependency>
```

## Notes

1. **Size Tracking**: Uses in-memory AtomicLong tracking instead of Redis STRLEN (which doesn't work on lists). Size is updated on append/ack operations.

2. **Thread Safety**: All operations use Lettuce async commands which are thread-safe. Size tracking uses AtomicLong for concurrent access.

3. **Error Handling**: All methods validate parameters and state. Connection errors propagate through CompletableFuture.

4. **Redis Cluster**: Structure supports RedisClusterClient for future scaling (not implemented yet).

5. **Key Prefixing**: Supports configurable key prefix to avoid collisions in shared Redis instances.
