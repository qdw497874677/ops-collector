package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Position管理服务
 * COLA: Application层服务
 *
 * <p>负责定期保存消费位置，支持增量恢复。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class PositionService {

    private static final Logger logger = LoggerFactory.getLogger(PositionService.class);

    private static final long CHECKPOINT_INTERVAL_SECONDS = 5;

    private final IPositionRepository positionRepository;
    private final ScheduledExecutorService scheduler;
    private final MeterRegistry meterRegistry;
    private volatile Position currentPosition;
    
    private final Counter checkpointCounter;
    private final Timer checkpointTimer;
    private final Counter checkpointFailures;

    public PositionService(IPositionRepository positionRepository, MeterRegistry meterRegistry) {
        this.positionRepository = positionRepository;
        this.meterRegistry = meterRegistry;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "position-checkpoint");
            thread.setDaemon(true);
            return thread;
        });

        if (meterRegistry != null) {
            this.checkpointCounter = Counter.builder("position_checkpoint_count")
                .description("Total checkpoint saves")
                .register(meterRegistry);
            this.checkpointTimer = Timer.builder("position_checkpoint_duration")
                .description("Checkpoint save duration")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meterRegistry);
            this.checkpointFailures = Counter.builder("position_checkpoint_failures")
                .description("Total checkpoint failures")
                .register(meterRegistry);
        } else {
            this.checkpointCounter = null;
            this.checkpointTimer = null;
            this.checkpointFailures = null;
            logger.warn("MeterRegistry not available, metrics will be disabled");
        }
    }

    /**
     * 启动定期检查点
     */
    public void start() {
        scheduler.scheduleAtFixedRate(
            this::checkpoint,
            CHECKPOINT_INTERVAL_SECONDS,
            CHECKPOINT_INTERVAL_SECONDS,
            TimeUnit.SECONDS
        );
        logger.info("Position checkpoint started, interval: {}s", CHECKPOINT_INTERVAL_SECONDS);
    }

    /**
     * 停止定期检查点
     */
    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("Position checkpoint stopped");
    }

    /**
     * 更新当前消费位置
     *
     * @param position 新位置
     */
    public void update(Position position) {
        this.currentPosition = position;
    }

    /**
     * 保存检查点
     */
    public void checkpoint() {
        Position pos = currentPosition;
        if (pos != null) {
            Runnable saveTask = () -> {
                positionRepository.save(pos)
                    .thenRun(() -> {
                        logger.debug("Checkpoint saved: {}", pos);
                        if (checkpointCounter != null) {
                            checkpointCounter.increment();
                        }
                    })
                    .exceptionally(e -> {
                        logger.error("Failed to save checkpoint: {}", pos, e);
                        if (checkpointFailures != null) {
                            checkpointFailures.increment();
                        }
                        return null;
                    });
            };

            if (checkpointTimer != null) {
                checkpointTimer.record(saveTask);
            } else {
                saveTask.run();
            }
        }
    }

    /**
     * 加载最后的消费位置
     *
     * @return 最后的消费位置，不存在时返回null
     */
    public Position loadLastPosition() {
        return positionRepository.last();
    }

    /**
     * 获取当前消费位置
     *
     * @return 当前位置
     */
    public Position getCurrentPosition() {
        return currentPosition;
    }
}
