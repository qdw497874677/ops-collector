package com.otel.gateway.infra.event;

/**
 * Persist success event.
 */
public final class PersistSuccessEvent {

    private final int partitionId;
    private final byte[] rawData;
    private final long fetchTime;
    private final long timestamp;

    public PersistSuccessEvent(final int partitionId,
            final byte[] rawData,
            final long fetchTime) {
        this.partitionId = partitionId;
        this.rawData = rawData;
        this.fetchTime = fetchTime;
        this.timestamp = System.currentTimeMillis();
    }

    public int getPartitionId() {
        return partitionId;
    }

    public byte[] getRawData() {
        return rawData;
    }

    public long getFetchTime() {
        return fetchTime;
    }

    public long getTimestamp() {
        return timestamp;
    }
}
