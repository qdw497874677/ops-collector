package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;
import com.otel.gateway.app.window.IWindower;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class SpanAggregationEngine implements IWindower<AggregatedSpan> {

    private static final Logger LOGGER =
        LoggerFactory.getLogger(SpanAggregationEngine.class);

    private final AggregationConfig config;
    private final ConcurrentHashMap<AggregationKey, AggregationState> states;

    public SpanAggregationEngine(final AggregationConfig config) {
        this.config = config;
        this.states = new ConcurrentHashMap<>();
    }

    @Override
    public Set<AggregatedSpan> assign(final DataPoint data) {
        try {
            AggregationKey key = AggregationKey.from(
                data,
                config.getGroupByAttributes());

            states.compute(key, (k, state) -> {
                if (state == null) {
                    state = new AggregationState(
                        key,
                        data.getTimestamp(),
                        config);
                }
                return state.addDataPoint(data);
            });

            return checkTrigger(key);

        } catch (Exception e) {
            LOGGER.error("Failed to assign data point", e);
            return Collections.emptySet();
        }
    }

    @Override
    public boolean shouldTrigger(
        final AggregatedSpan window,
        final long currentWatermark) {
        // Will be implemented in Task 7
        return false;
    }

    @Override
    public AggregatedSpan merge(
        final AggregatedSpan s1,
        final AggregatedSpan s2) {
        if (s1 == null) {
            return s2;
        }
        if (s2 == null) {
            return s1;
        }
        if (!s1.getKey().equals(s2.getKey())) {
            throw new IllegalArgumentException("Cannot merge spans with different keys");
        }

        var mergedAttrs = new java.util.HashMap<>(s1.getMergedAttributes());
        mergedAttrs.putAll(s2.getMergedAttributes());

        long mergedDuration = Math.max(s1.getDuration(), s2.getDuration());

        TriggerType mergedTrigger = s1.getTriggerType() == TriggerType.ATTRIBUTE || 
                                 s2.getTriggerType() == TriggerType.ATTRIBUTE
                                 ? TriggerType.ATTRIBUTE 
                                 : TriggerType.TIMEOUT;

        return new AggregatedSpan(
            s1.getKey(),
            java.util.Map.copyOf(mergedAttrs),
            mergedDuration,
            mergedTrigger
        );
    }

    private Set<AggregatedSpan> checkTrigger(final AggregationKey key) {
        AggregationState[] removedState = new AggregationState[1];
        TriggerType[] triggerType = new TriggerType[1];

        states.computeIfPresent(key, (k, state) -> {
            // 1. Attribute trigger: check for end window attribute
            if (config.getEndWindowAttribute() != null &&
                state.hasAttribute(config.getEndWindowAttribute())) {
                removedState[0] = state;
                triggerType[0] = TriggerType.ATTRIBUTE;
                return null; // Remove from map
            }

            // 2. Time trigger: check max window duration
            long windowDuration = System.currentTimeMillis() - state.getStartTime();
            if (windowDuration >= config.getMaxWindowDuration().toMillis()) {
                removedState[0] = state;
                triggerType[0] = TriggerType.TIMEOUT;
                return null; // Remove from map
            }

            return state; // Keep in map
        });

        if (removedState[0] != null) {
            AggregatedSpan span = removedState[0].toAggregatedSpan(triggerType[0]);
            return Collections.singleton(span);
        }

        return Collections.emptySet();
    }

    private Set<AggregatedSpan> emitAndRemove(
        final AggregationKey key,
        final AggregationState state,
        final TriggerType triggerType) {
        AggregatedSpan result = state.toAggregatedSpan(triggerType);
        states.remove(key);
        return Collections.singleton(result);
    }

    public Set<AggregatedSpan> checkTimeouts() {
        // Create snapshot of keys to avoid ConcurrentModificationException
        Set<AggregationKey> keySnapshot = new java.util.HashSet<>(states.keySet());
        
        Set<AggregatedSpan> result = new HashSet<>();
        for (AggregationKey key : keySnapshot) {
            result.addAll(checkTrigger(key));
        }
        return result;
    }
}
