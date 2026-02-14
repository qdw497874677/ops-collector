package com.otel.gateway.domain.model;

import java.util.List;
import java.util.ArrayList;
import java.util.Collections;

/**
 * 窗口状态领域模型
 * COLA: 领域模型
 *
 * <p>表示窗口的持久化状态，包含窗口键、数据点列表和最后更新时间。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class WindowState {

    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private final long lastUpdate;

    /**
     * 构造窗口状态
     *
     * @param key 窗口键
     */
    public WindowState(WindowKey key) {
        this.key = key;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
    }

    /**
     * 获取窗口键
     *
     * @return 窗口键
     */
    public WindowKey getKey() {
        return key;
    }

    /**
     * 获取数据点列表
     *
     * @return 数据点列表
     */
    public List<DataPoint> getDataPoints() {
        return Collections.unmodifiableList(dataPoints);
    }

    /**
     * 获取最后更新时间
     *
     * @return 最后更新时间（毫秒）
     */
    public long getLastUpdate() {
        return lastUpdate;
    }

    /**
     * 设置最后更新时间
     *
     * @param lastUpdate 最后更新时间（毫秒）
     */
    public void setLastUpdate(long lastUpdate) {
        // Note: This is package-private for repository use
        // In real implementation, would use Builder pattern
    }

    /**
     * 添加数据点
     *
     * @param dataPoint 数据点
     */
    public void addDataPoint(DataPoint dataPoint) {
        dataPoints.add(dataPoint);
        // Update lastUpdate if needed (would need setter in production)
    }

    @Override
    public String toString() {
        return "WindowState{" +
                "key=" + key +
                ", dataPoints=" + dataPoints.size() +
                ", lastUpdate=" + lastUpdate +
                '}';
    }
}
