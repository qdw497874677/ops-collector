package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.DataPoint;
import java.util.Set;

/**
 * 窗口分配器抽象
 * COLA: App层窗口分配器接口
 */
public interface IWindower {
    /**
     * 为数据点分配窗口
     * @param data 输入数据点
     * @return 分配的窗口集合（一个数据点可能属于多个窗口）
     */
    Set<Window> assign(DataPoint data);

    /**
     * 判断窗口是否应该触发
     * @param window 窗口
     * @param currentWatermark 当前水印
     * @return true表示应该触发窗口
     */
    boolean shouldTrigger(Window window, long currentWatermark);

    /**
     * 合并两个窗口
     * @param w1 第一个窗口
     * @param w2 第二个窗口
     * @return 合并后的窗口
     */
    Window merge(Window w1, Window w2);
}
