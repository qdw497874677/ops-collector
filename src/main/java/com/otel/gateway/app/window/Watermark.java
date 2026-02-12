package com.otel.gateway.app.window;

import java.time.Duration;

/**
 * 水印机制
 * 用于处理乱序数据
 */
public class Watermark {
    private final Duration allowedLateness;
    private volatile long currentWatermark = Long.MIN_VALUE;

    /**
     * 构造一个Watermark实例
     * 
     * @param allowedLateness 允许的数据延迟时间
     */
    public Watermark(Duration allowedLateness) {
        this.allowedLateness = allowedLateness;
    }

    /**
     * 更新水印值
     * 水印值 = max(当前水印值, 当前时间 - 允许延迟时间)
     * 
     * @param eventTime 事件时间（此参数在当前实现中未使用，保留用于未来扩展）
     */
    public void update(long eventTime) {
        long watermark = System.currentTimeMillis() - allowedLateness.toMillis();
        currentWatermark = Math.max(currentWatermark, watermark);
    }

    /**
     * 判断给定的事件时间是否迟到
     * 
     * @param eventTime 事件时间戳
     * @return 如果事件时间小于当前水印值，则返回true表示数据迟到
     */
    public boolean isLate(long eventTime) {
        return eventTime < currentWatermark;
    }

    /**
     * 获取当前水印值
     * 
     * @return 当前水印时间戳
     */
    public long getCurrent() {
        return currentWatermark;
    }

    /**
     * 获取允许的数据延迟时间
     * 
     * @return 允许的延迟时长
     */
    public Duration getAllowedLateness() {
        return allowedLateness;
    }
}
