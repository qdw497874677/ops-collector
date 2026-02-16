package com.otel.gateway.domain.model;

/**
 * WAL Position Value Object
 * COLA: Domain layer value object, immutable
 *
 * <p>Represents a position in WAL, containing partition ID, sequence number, and timestamp.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class Position implements Comparable<Position> {

    private final int partitionId;
    private final long sequence;
    private final long timestamp;

    public Position(long sequence, long timestamp) {
        this(0, sequence, timestamp);
    }

    public Position(int partitionId, long sequence, long timestamp) {
        this.partitionId = partitionId;
        this.sequence = sequence;
        this.timestamp = timestamp;
    }

    public int getPartitionId() {
        return partitionId;
    }

    public long getSequence() {
        return sequence;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public int compareTo(Position other) {
        int partitionCompare = Integer.compare(this.partitionId, other.partitionId);
        if (partitionCompare != 0) {
            return partitionCompare;
        }
        return Long.compare(this.sequence, other.sequence);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof Position)) return false;
        Position other = (Position) obj;
        return partitionId == other.partitionId && sequence == other.sequence;
    }

    @Override
    public int hashCode() {
        return 31 * Integer.hashCode(partitionId) + Long.hashCode(sequence);
    }

    @Override
    public String toString() {
        return "Position{" +
                "partitionId=" + partitionId +
                ", sequence=" + sequence +
                ", timestamp=" + timestamp +
                '}';
    }
}
