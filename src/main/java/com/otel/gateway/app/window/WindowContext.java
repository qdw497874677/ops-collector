package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowType;
import com.otel.gateway.domain.model.WindowedData;

import java.util.List;
import java.util.ArrayList;

/**
 * 窗口上下文
 * COLA: 管理窗口状态
 *
 * <p>WindowContext负责管理活动窗口的状态，包括数据点的累积、窗口触发和状态持久化。
 * 它是线程安全的，支持并发数据点添加。</p>
 *
 * <p>主要职责：</p>
 * <ul>
 *   <li>累积数据点到窗口中</li>
 *   <li>跟踪最后更新时间</li>
 *   <li>触发窗口并重置状态</li>
 *   <li>转换为可持久化的WindowState</li>
 * </ul>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class WindowContext {

    /** 窗口键. */
    private final WindowKey key;
    /** 窗口对象. */
    private final Window window;
    /** 数据点列表. */
    private final List<DataPoint> dataPoints;
    /** 最后更新时间. */
    private long lastUpdate;

    /**
     * 构造窗口上下文
     *
     * @param key 窗口键，标识唯一的窗口
     * @param window 窗口对象，包含窗口的元数据
     * @throws IllegalArgumentException 如果key或window为null
     */
    public WindowContext(WindowKey key, Window window) {
        if (key == null) {
            throw new IllegalArgumentException("WindowKey cannot be null");
        }
        if (window == null) {
            throw new IllegalArgumentException("Window cannot be null");
        }
        this.key = key;
        this.window = window;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
    }

    /**
     * 添加数据点到窗口
     *
     * <p>此方法是线程安全的，支持并发调用。数据点会被添加到内部列表中，
     * 并更新最后更新时间。</p>
     *
     * @param data 要添加的数据点
     * @throws IllegalArgumentException 如果data为null
     */
    public synchronized void addDataPoint(DataPoint data) {
        if (data == null) {
            throw new IllegalArgumentException("DataPoint cannot be null");
        }
        dataPoints.add(data);
        long timestamp = data.getTimestamp();
        if (timestamp > lastUpdate) {
            lastUpdate = timestamp;
        }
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
     * 获取窗口对象
     *
     * @return 窗口对象
     */
    public Window getWindow() {
        return window;
    }

    /**
     * 获取数据点列表的防御性副本
     *
     * <p>返回的列表是新的ArrayList实例，修改返回的列表不会影响内部状态。</p>
     *
     * @return 数据点列表的副本
     */
    public List<DataPoint> getDataPoints() {
        return new ArrayList<>(dataPoints);
    }

    /**
     * 获取数据点数量
     *
     * @return 当前数据点数量
     */
    public int getDataPointCount() {
        return dataPoints.size();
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
     * 触发窗口输出并重置状态
     *
     * <p>此方法会：</p>
     * <ol>
     *   <li>创建当前数据点的防御性副本</li>
     *   <li>清空内部数据点列表</li>
     *   <li>返回包含所有数据点的WindowedData对象</li>
     * </ol>
     *
     * <p>此方法是线程安全的，确保在多线程环境下正确地清空和返回数据。</p>
     *
     * @return 包含所有累积数据点的WindowedData对象
     */
    public synchronized WindowedData emitAndReset() {
        List<DataPoint> result = new ArrayList<>(dataPoints);
        dataPoints.clear();
        return new WindowedData(key, result, WindowType.SESSION_MERGED);
    }

    /**
     * 转换为可持久化的WindowState
     *
     * <p>此方法创建一个WindowState对象，用于窗口状态的持久化和恢复。
     * 返回的WindowState包含窗口键、数据点列表和最后更新时间。</p>
     *
     * @return 包含当前窗口状态的WindowState对象
     */
    public synchronized WindowState toState() {
        WindowState state = new WindowState(key);
        for (DataPoint dp : dataPoints) {
            state.addDataPoint(dp);
        }
        return state;
    }

    /**
     * 检查窗口是否为空
     *
     * @return 如果窗口中没有数据点则返回true
     */
    public boolean isEmpty() {
        return dataPoints.isEmpty();
    }

    /**
     * 获取窗口的字符串表示
     *
     * @return 包含窗口键、数据点数量和最后更新时间的字符串
     */
    @Override
    public String toString() {
        return "WindowContext{" +
                "key=" + key +
                ", dataPoints=" + dataPoints.size() +
                ", lastUpdate=" + lastUpdate +
                '}';
    }
}
