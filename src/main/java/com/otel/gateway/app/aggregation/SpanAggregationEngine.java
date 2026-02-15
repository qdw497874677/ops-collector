package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;
import com.otel.gateway.app.window.IWindower;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SpanAggregationEngine implements IWindower<AggregatedSpan> {

    private static final Logger logger = LoggerFactory.getLogger(SpanAggregationEngine.class);

    private final AggregationConfig config;
    private final ConcurrentHashMap<AggregationKey, AggregationState> states;

    public SpanAggregationEngine(AggregationConfig config) {
        this.config = config;
        this.states = new ConcurrentHashMap<>();
    }

    @Override
    public Set<AggregatedSpan> assign(DataPoint data) {
        try {
            AggregationKey key = AggregationKey.from(data, config.getGroupByAttributes());

            states.compute(key, (k, state) -> {
                if (state == null) {
                    return new AggregationState(key, data.getTimestamp(), config);
                }
                return state.addDataPoint(data);
            });

            return checkTrigger(key);

        } catch (Exception e) {
            logger.error("Failed to assign data point", e);
            return Collections.emptySet();
        }
    }

    @Override
    public boolean shouldTrigger(AggregatedSpan window, long currentWatermark) {
        // Will be implemented in Task 7
        return false;
    }

    @Override
    public AggregatedSpan merge(AggregatedSpan s1, AggregatedSpan s2) {
        // TODO: Implement for delayed data
        throw new UnsupportedOperationException("merge not yet implemented");
    }

    private Set<AggregatedSpan> checkTrigger(AggregationKey key) {
        AggregationState state = states.get(key);
        if (state == null) {
            return Collections.emptySet();
        }

        // 1. Attribute trigger: check for end window attribute
        if (config.getEndWindowAttribute() != null) {
            if (state.hasAttribute(config.getEndWindowAttribute())) {
                return emitAndRemove(key, state, TriggerType.ATTRIBUTE);
            }
        }

        // 2. Time trigger: check max window duration
        long windowDuration = System.currentTimeMillis() - state.getStartTime();
        if (windowDuration >= config.getMaxWindowDuration().toMillis()) {
            return emitAndRemove(key, state, TriggerType.TIMEOUT);
        }

        return Collections.emptySet();
    }

    private Set<AggregatedSpan> emitAndRemove(
        AggregationKey key,
        AggregationState state,
        TriggerType triggerType
    ) {
        AggregatedSpan result = state.toAggregatedSpan(triggerType);
        states.remove(key);
        return Collections.singleton(result);
    }

    public Set<AggregatedSpan> checkTimeouts() {
        Set<AggregatedSpan> result = Collections.emptySet();
        for (AggregationKey key : states.keySet()) {
            result = Set.copyOf(Collections.unmodifiableSet(
                new java.util.HashSet<>(result) {{
                    addAll(checkTrigger(key));
                }}
            ));
        }
        return result;
    }
}
