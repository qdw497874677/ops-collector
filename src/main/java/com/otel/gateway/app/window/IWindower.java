package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.DataPoint;
import java.util.Set;

/**
 * 窗口分配器抽象
 * COLA: App层窗口分配器接口
 * @param <T> 窗口/聚合结果类型
 */
public interface IWindower<T> {
    /**
     * 为数据点分配窗口
     * @param data 输入数据点
     * @return 分配的窗口集合（一个数据点可能属于多个窗口）
     */
    Set<T> assign(DataPoint data);

    /**
     * 判断窗口是否应该触发
     * @param window 窗口
     * @param currentWatermark 当前水印
     * @return true表示应该触发窗口
     */
    boolean shouldTrigger(T window, long currentWatermark);

    /**
     * 合并两个窗口
     * @param w1 第一个窗口
     * @param w2 第二个窗口
     * @return 合并后的窗口
     */
    T merge(T w1, T w2);
}
