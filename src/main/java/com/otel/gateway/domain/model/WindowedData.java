package com.otel.gateway.domain.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Collections;
import java.util.Objects;

/**
 * 窗口化数据
 * COLA: 领域模型
 *
 * <p>表示窗口处理后的输出数据，包含窗口键、数据点列表和窗口类型。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class WindowedData {

    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private final WindowType type;

    /**
     * 构造窗口化数据
     *
     * @param key 窗口键
     * @param dataPoints 数据点列表，null会被转换为空列表
     * @param type 窗口类型
     */
    public WindowedData(WindowKey key, List<DataPoint> dataPoints, WindowType type) {
        this.key = key;
        this.dataPoints = dataPoints != null
                ? Collections.unmodifiableList(new ArrayList<>(dataPoints))
                : Collections.emptyList();
        this.type = type;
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
     * <p>返回的列表是不可变的。</p>
     *
     * @return 数据点列表
     */
    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    /**
     * 获取窗口类型
     *
     * @return 窗口类型
     */
    public WindowType getType() {
        return type;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        WindowedData that = (WindowedData) o;
        return Objects.equals(key, that.key) &&
                Objects.equals(dataPoints, that.dataPoints) &&
                Objects.equals(type, that.type);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, dataPoints, type);
    }

    @Override
    public String toString() {
        return "WindowedData{" +
                "key=" + key +
                ", dataPoints=" + dataPoints.size() +
                ", type=" + type +
                '}';
    }
}
