package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.infra.wal.Record;
import com.otel.gateway.app.service.IWindowEngine;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public final class WALConsumerService implements IWALConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(WALConsumerService.class);

    private final IWAL wal;
    private final IWindowEngine windowEngine;
    private final PositionService positionService;
    private final MeterRegistry meterRegistry;
    
    private final AtomicLong recordsConsumed = new AtomicLong(0);
    private final Counter consumptionErrors;
    private final Timer recoveryTimer;

    public WALConsumerService(IWAL wal, IWindowEngine windowEngine, PositionService positionService, MeterRegistry meterRegistry) {
        this.wal = wal;
        this.windowEngine = windowEngine;
        this.positionService = positionService;
        this.meterRegistry = meterRegistry;

        if (meterRegistry != null) {
            Gauge.builder("wal_consumer_lag", wal, w -> {
                try {
                    return w.getUsedSize().join() - w.getMaxSize().join();
                } catch (Exception e) {
                    return 0;
                }
            }).description("Unconsumed WAL records").register(meterRegistry);

            this.consumptionErrors = Counter.builder("wal_consumer_errors")
                .description("Total consumption errors")
                .register(meterRegistry);

            this.recoveryTimer = Timer.builder("recovery_time_ms")
                .description("WAL recovery time")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);

            Gauge.builder("wal_records_consumed", recordsConsumed, AtomicLong::get)
                .description("Total records consumed")
                .register(meterRegistry);
        } else {
            this.consumptionErrors = null;
            this.recoveryTimer = null;
            logger.warn("MeterRegistry not available, metrics will be disabled");
        }
    }

    @Override
    public Flux<AggregatedSpan> startConsumption() {
        Position startPosition = positionService.loadLastPosition();
        logger.info("Starting WAL consumption from position: {}", startPosition);

        Flux<AggregatedSpan> consumption = wal.readAll()
            .filter(record -> {
                if (startPosition == null) {
                    return true;
                }
                return record.getPosition().compareTo(startPosition) > 0;
            })
            .doOnNext(record -> {
                logger.debug("Consumed record: position={}", record.getPosition());
                positionService.update(record.getPosition());
                recordsConsumed.incrementAndGet();
            })
            .map(record -> deserializeDataPoint(record.getData()))
            .flatMap(dataPoint -> {
                windowEngine.process(Flux.just(dataPoint));
                return Flux.<AggregatedSpan>empty();
            })
            .concatWith(Flux.defer(() -> {
                logger.info("WAL consumption complete, checking timeouts");
                return Flux.fromIterable(checkTimeouts());
            }))
            .doOnComplete(() -> {
                logger.info("WAL consumption complete");
                positionService.checkpoint();
            })
            .doOnError(e -> {
                logger.error("WAL consumption error", e);
                if (consumptionErrors != null) {
                    consumptionErrors.increment();
                }
            })
            .filter(aggregatedSpan -> aggregatedSpan != null);

        if (recoveryTimer != null) {
            return recoveryTimer.record(() -> consumption);
        }
        return consumption;
    }

    private DataPoint deserializeDataPoint(byte[] data) {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data);
             DataInputStream dis = new DataInputStream(bais)) {
            
            int attributesSize = dis.readInt();
            Map<String, String> attributes = new java.util.HashMap<>();
            for (int i = 0; i < attributesSize; i++) {
                String key = dis.readUTF();
                String value = dis.readUTF();
                attributes.put(key, value);
            }
            
            long timestamp = dis.readLong();
            int traceDataLength = dis.readInt();
            byte[] traceData = new byte[traceDataLength];
            dis.readFully(traceData);
            
            return DataPoint.builder()
                .attributes(attributes)
                .timestamp(timestamp)
                .traceData(traceData)
                .build();
                
        } catch (IOException e) {
            logger.error("Failed to deserialize data point", e);
            throw new RuntimeException("Failed to deserialize data point", e);
        }
    }

    private java.util.Collection<AggregatedSpan> checkTimeouts() {
        return java.util.Collections.emptyList();
    }
}
