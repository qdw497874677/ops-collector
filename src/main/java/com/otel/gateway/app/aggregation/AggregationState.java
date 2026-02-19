package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 聚合状态.
 */
public final class AggregationState {
    /** 聚合键. */
    private final AggregationKey key;
    /** 起始时间（毫秒）. */
    private final long startTime;
    /** 数据点列表. */
    private final List<DataPoint> dataPoints;
    /** 合并后的属性. */
    private final Map<String, String> mergedAttributes;
    /** 聚合配置. */
    private final AggregationConfig config;
    /** 属性合并器. */
    private final AttributeMerger attributeMerger;

    /**
     * 构造函数.
     * @param key 聚合键
     * @param startTime 起始时间
     * @param config 聚合配置
     */
    public AggregationState(
            final AggregationKey key,
            final long startTime,
            final AggregationConfig config) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = new ArrayList<>();
        this.mergedAttributes = Map.of();
        this.config = config;
        this.attributeMerger = new AttributeMerger(config.getAttributeStrategies());
    }

    /**
     * 私有构造函数（用于创建新实例）.
     * @param key 聚合键
     * @param start 起始时间
     * @param points 数据点列表
     * @param attrs 合并后的属性
     * @param cfg 聚合配置
     */
    private AggregationState(
            final AggregationKey key,
            final long start,
            final List<DataPoint> points,
            final Map<String, String> attrs,
            final AggregationConfig cfg) {
        this.key = key;
        this.startTime = start;
        this.dataPoints = new ArrayList<>(points);
        this.mergedAttributes = Map.copyOf(attrs);
        this.config = cfg;
        this.attributeMerger = new AttributeMerger(cfg.getAttributeStrategies());
    }

    /**
     * 添加数据点.
     * @param dp 数据点
     * @return 新的聚合状态
     */
    public AggregationState addDataPoint(final DataPoint dp) {
        final Map<String, String> updatedAttrs = attributeMerger.merge(
            Collections.singletonList(dp),
            this.mergedAttributes
        );

        final List<DataPoint> updatedPoints = new ArrayList<>(this.dataPoints);
        updatedPoints.add(dp);

        return new AggregationState(
            key, startTime, updatedPoints, updatedAttrs, config);
    }

    /**
     * 转换为聚合后的Span.
     * @param triggerType 触发类型
     * @return 聚合后的Span
     */
    public AggregatedSpan toAggregatedSpan(final TriggerType triggerType) {
        return new AggregatedSpan(
            key,
            mergedAttributes,
            calculateDuration(),
            triggerType
        );
    }

    /**
     * 计算持续时间.
     * @return 持续时间（毫秒）
     */
    private long calculateDuration() {
        if (dataPoints.isEmpty()) {
            return 0L;
        }
        return System.currentTimeMillis() - startTime;
    }

    /**
     * 获取聚合键.
     * @return 聚合键
     */
    public AggregationKey getKey() {
        return key;
    }

    /**
     * 获取起始时间.
     * @return 起始时间（毫秒）
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * 获取数据点列表.
     * @return 不可修改的数据点列表
     */
    public List<DataPoint> getDataPoints() {
        return Collections.unmodifiableList(dataPoints);
    }

    /**
     * 获取合并后的属性.
     * @return 合并后的属性Map
     */
    public Map<String, String> getMergedAttributes() {
        return mergedAttributes;
    }

    /**
     * 检查是否包含指定属性.
     * @param attrName 属性名
     * @return true表示存在且非空
     */
    public boolean hasAttribute(final String attrName) {
        return mergedAttributes.containsKey(attrName)
               && mergedAttributes.get(attrName) != null
               && !mergedAttributes.get(attrName).isEmpty();
    }
}
