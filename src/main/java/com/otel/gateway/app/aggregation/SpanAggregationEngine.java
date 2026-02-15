package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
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
            logger.error("Failed to assign data point: {}", e.getMessage());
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
        // Will be implemented in Task 7
        return Collections.emptySet();
    }
}
