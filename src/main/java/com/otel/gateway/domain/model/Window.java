package com.otel.gateway.domain.model;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 窗口领域模型
 * COLA: 领域模型
 *
 * <p>表示一个时间窗口，包含窗口键、开始时间和数据点列表。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class Window {

    private final WindowKey key;
    private final long startTime;
    private final List<DataPoint> dataPoints;
    private final WindowType windowType;

    /**
     * 构造窗口
     *
     * @param key 窗口键
     * @param startTime 窗口开始时间（毫秒）
     * @param dataPoints 数据点列表，null会被转换为空列表
     */
    public Window(WindowKey key, long startTime, List<DataPoint> dataPoints) {
        this(key, startTime, dataPoints, WindowType.SESSION);
    }

    /**
     * 构造窗口
     *
     * @param key 窗口键
     * @param startTime 窗口开始时间（毫秒）
     * @param dataPoints 数据点列表，null会被转换为空列表
     * @param windowType 窗口类型
     */
    public Window(WindowKey key, long startTime, List<DataPoint> dataPoints, WindowType windowType) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = dataPoints != null
                ? Collections.unmodifiableList(new ArrayList<>(dataPoints))
                : Collections.emptyList();
        this.windowType = windowType != null ? windowType : WindowType.SESSION;
    }

    /**
     * 检查窗口是否已过期
     *
     * @param currentTime 当前时间
     * @param sessionGap 会话间隔
     * @return 如果窗口为空且超过2倍sessionGap则返回true
     */
    public boolean isExpired(long currentTime, Duration sessionGap) {
        return dataPoints.isEmpty()
                && (currentTime - getLastUpdateTime()) > sessionGap.toMillis() * 2;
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
     * 获取窗口开始时间
     *
     * @return 开始时间（毫秒）
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * 获取数据点列表
     *
     * <p>返回的列表是不可变的，任何修改尝试都会抛出异常。</p>
     *
     * @return 数据点列表
     */
    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    /**
     * 获取最后更新时间
     *
     * @return 最后更新时间（毫秒），如果无数据则返回开始时间
     */
    public long getLastUpdateTime() {
        return dataPoints.isEmpty()
                ? startTime
                : dataPoints.get(dataPoints.size() - 1).getTimestamp();
    }

    /**
     * 获取窗口类型
     *
     * @return 窗口类型
     */
    public WindowType getWindowType() {
        return windowType;
    }

    /**
     * 创建一个新窗口，使用指定的窗口类型
     *
     * @param windowType 新的窗口类型
     * @return 新的Window对象
     */
    public Window withWindowType(WindowType windowType) {
        return new Window(
            this.key,
            this.startTime,
            this.dataPoints,
            windowType
        );
    }

    /**
     * 创建一个新窗口，包含当前窗口的所有数据点以及新添加的数据点
     *
     * @param dataPoint 要添加的数据点
     * @return 新的Window对象
     */
    public Window withAddedDataPoint(DataPoint dataPoint) {
        List<DataPoint> newDataPoints = new ArrayList<>(this.dataPoints);
        newDataPoints.add(dataPoint);
        return new Window(this.key, this.startTime, newDataPoints, this.windowType);
    }

    @Override
    public String toString() {
        return "Window{" +
                "key=" + key +
                ", startTime=" + startTime +
                ", dataPoints=" + dataPoints.size() +
                ", lastUpdate=" + getLastUpdateTime() +
                ", windowType=" + windowType +
                '}';
    }
}
