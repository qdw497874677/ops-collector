package com.otel.gateway.domain.model;

/**
 * WAL Position Value Object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class Position implements Comparable<Position> {

    /** The partition ID. */
    private final int partitionId;

    /** The sequence number. */
    private final long sequence;

    /** The timestamp. */
    private final long timestamp;

    /**
     * Constructs a Position with default partition.
     *
     * @param pSequence the sequence number
     * @param pTimestamp the timestamp
     */
    public Position(final long pSequence, final long pTimestamp) {
        this(0, pSequence, pTimestamp);
    }

    /**
     * Constructs a Position.
     *
     * @param pPartitionId the partition ID
     * @param pSequence the sequence number
     * @param pTimestamp the timestamp
     */
    public Position(
            final int pPartitionId,
            final long pSequence,
            final long pTimestamp) {
        this.partitionId = pPartitionId;
        this.sequence = pSequence;
        this.timestamp = pTimestamp;
    }

    /**
     * Gets the partition ID.
     *
     * @return the partition ID
     */
    public int getPartitionId() {
        return partitionId;
    }

    /**
     * Gets the sequence.
     *
     * @return the sequence
     */
    public long getSequence() {
        return sequence;
    }

    /**
     * Gets the timestamp.
     *
     * @return the timestamp
     */
    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public int compareTo(final Position pOther) {
        int partitionCompare = Integer.compare(
                this.partitionId, pOther.partitionId);
        if (partitionCompare != 0) {
            return partitionCompare;
        }
        return Long.compare(this.sequence, pOther.sequence);
    }

    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Position)) {
            return false;
        }
        final Position other = (Position) obj;
        return partitionId == other.partitionId
                && sequence == other.sequence;
    }

    @Override
    public int hashCode() {
        final int prime = 31;
        return prime * Integer.hashCode(partitionId)
                + Long.hashCode(sequence);
    }

    @Override
    public String toString() {
        return "Position{"
                + "partitionId=" + partitionId
                + ", sequence=" + sequence
                + ", timestamp=" + timestamp
                + '}';
    }
}
