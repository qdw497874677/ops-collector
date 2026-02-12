package com.otel.gateway.infra.wal;

/**
 * WAL位置标识
 * COLA: 值对象，不可变
 *
 * <p>表示WAL中的一条记录位置，包含序列号和时间戳。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class Position implements Comparable<Position> {

    private final long sequence;
    private final long timestamp;

    /**
     * 构造位置对象
     *
     * @param sequence 序列号
     * @param timestamp 时间戳
     */
    public Position(long sequence, long timestamp) {
        this.sequence = sequence;
        this.timestamp = timestamp;
    }

    /**
     * 获取序列号
     *
     * @return 序列号
     */
    public long getSequence() {
        return sequence;
    }

    /**
     * 获取时间戳
     *
     * @return 时间戳
     */
    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public int compareTo(Position other) {
        return Long.compare(this.sequence, other.sequence);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Position)) {
            return false;
        }
        Position other = (Position) obj;
        return sequence == other.sequence;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(sequence);
    }

    @Override
    public String toString() {
        return "Position{" +
                "sequence=" + sequence +
                ", timestamp=" + timestamp +
                '}';
    }
}
