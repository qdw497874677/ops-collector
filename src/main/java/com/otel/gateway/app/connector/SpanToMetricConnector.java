package com.otel.gateway.app.connector;

import com.otel.gateway.domain.connector.IConnector;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.MetricData;
import com.otel.gateway.domain.model.MetricsBatch;
import com.otel.gateway.domain.model.SignalType;
import com.otel.gateway.domain.model.Window;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

/**
 * Connector that transforms Window (containing trace spans) to MetricsBatch.
 * Generates span count and latency metrics.
 */
public final class SpanToMetricConnector
        implements IConnector<Window, MetricsBatch> {

    /** Logger instance for this class. */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(SpanToMetricConnector.class);

    /** Attribute key for latency in milliseconds. */
    private static final String LATENCY_ATTR = "latency_ms";

    @Override
    public SignalType inputType() {
        return SignalType.TRACES;
    }

    @Override
    public SignalType outputType() {
        return SignalType.METRICS;
    }

    @Override
    public Mono<MetricsBatch> connect(final Window input) {
        if (input == null || input.getDataPoints().isEmpty()) {
            LOGGER.debug("Empty or null window, returning empty batch");
            return Mono.just(MetricsBatch.empty());
        }

        LOGGER.debug("Processing window with {} data points",
                input.getDataPoints().size());

        List<DataPoint> dataPoints = input.getDataPoints();
        Map<String, String> commonAttrs =
                extractCommonAttributes(dataPoints);

        double count = dataPoints.size();
        double minLatency = Double.MAX_VALUE;
        double maxLatency = Double.MIN_VALUE;
        double totalLatency = 0;
        int latencyCount = 0;

        for (DataPoint dp : dataPoints) {
            String latencyStr = dp.getAttributes().get(LATENCY_ATTR);
            if (latencyStr != null) {
                try {
                    double latency = Double.parseDouble(latencyStr);
                    minLatency = Math.min(minLatency, latency);
                    maxLatency = Math.max(maxLatency, latency);
                    totalLatency += latency;
                    latencyCount++;
                } catch (NumberFormatException e) {
                    LOGGER.warn("Invalid latency value: {}", latencyStr);
                }
            }
        }

        if (latencyCount == 0) {
            minLatency = 0;
            maxLatency = 0;
        }

        double avgLatency = latencyCount > 0 ? totalLatency / latencyCount : 0;
        double rangeLatency = maxLatency - minLatency;

        long timestamp = dataPoints.get(dataPoints.size() - 1).getTimestamp();

        MetricData countMetric = MetricData.builder()
                .name("span.count")
                .type(MetricData.Type.COUNTER)
                .value(count)
                .timestamp(timestamp)
                .attributes(commonAttrs)
                .build();

        MetricData minLatencyMetric = MetricData.builder()
                .name("span.latency.min")
                .type(MetricData.Type.GAUGE)
                .value(minLatency)
                .timestamp(timestamp)
                .attributes(commonAttrs)
                .build();

        MetricData maxLatencyMetric = MetricData.builder()
                .name("span.latency.max")
                .type(MetricData.Type.GAUGE)
                .value(maxLatency)
                .timestamp(timestamp)
                .attributes(commonAttrs)
                .build();

        MetricData avgLatencyMetric = MetricData.builder()
                .name("span.latency.avg")
                .type(MetricData.Type.GAUGE)
                .value(avgLatency)
                .timestamp(timestamp)
                .attributes(commonAttrs)
                .build();

        MetricData rangeLatencyMetric = MetricData.builder()
                .name("span.latency.range")
                .type(MetricData.Type.GAUGE)
                .value(rangeLatency)
                .timestamp(timestamp)
                .attributes(commonAttrs)
                .build();

        MetricsBatch batch = MetricsBatch.of(
                countMetric,
                minLatencyMetric,
                maxLatencyMetric,
                avgLatencyMetric,
                rangeLatencyMetric
        );

        LOGGER.debug("Generated {} metrics from {} spans",
                batch.size(), count);

        return Mono.just(batch);
    }

    private Map<String, String> extractCommonAttributes(
            final List<DataPoint> dataPoints) {
        if (dataPoints.isEmpty()) {
            return new HashMap<>();
        }

        Map<String, String> attributes = new HashMap<>();
        DataPoint first = dataPoints.get(0);

        for (Map.Entry<String, String> entry
                : first.getAttributes().entrySet()) {
            if (!LATENCY_ATTR.equals(entry.getKey())) {
                attributes.put(entry.getKey(), entry.getValue());
            }
        }

        return attributes;
    }
}
