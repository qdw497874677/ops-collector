package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.Position;

/**
 * WAL记录
 *
 * <p>表示存储在WAL中的一条数据记录，包含位置、数据和时间戳。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class Record {

    private final Position position;
    private final byte[] data;
    private final long timestamp;

    /**
     * 构造WAL记录
     *
     * @param position 位置信息
     * @param data 数据内容
     */
    public Record(Position position, byte[] data) {
        this.position = position;
        this.data = data;
        this.timestamp = System.currentTimeMillis();
    }

    /**
     * 获取位置信息
     *
     * @return 位置
     */
    public Position getPosition() {
        return position;
    }

    /**
     * 获取数据内容
     *
     * @return 数据副本
     */
    public byte[] getData() {
        return data;
    }

    /**
     * 获取记录时间戳
     *
     * @return 时间戳
     */
    public long getTimestamp() {
        return timestamp;
    }
}
