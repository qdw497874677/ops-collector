package com.otel.gateway.app.partition;

import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 心跳调度器
 * COLA: Application层
 *
 * <p>定期向Redis续约实例心跳，防止实例被误判为过期。</p>
 *
 * <p>使用单线程ScheduledExecutorService以固定速率续约心跳。</p>
 */
public class HeartbeatScheduler {

    private static final Logger logger = LoggerFactory.getLogger(HeartbeatScheduler.class);

    private final RedisInstanceRegistry registry;
    private final String instanceId;
    private final long intervalSeconds;
    private final AtomicBoolean running;
    private ScheduledExecutorService scheduler;

    /**
     * 创建心跳调度器
     *
     * @param registry Redis实例注册表
     * @param instanceId 实例ID
     * @param intervalSeconds 心跳间隔（秒）
     */
    public HeartbeatScheduler(RedisInstanceRegistry registry, String instanceId, long intervalSeconds) {
        this.registry = registry;
        this.instanceId = instanceId;
        this.intervalSeconds = intervalSeconds;
        this.running = new AtomicBoolean(false);
        logger.info("HeartbeatScheduler created for instance: {} with interval: {}s", instanceId, intervalSeconds);
    }

    /**
     * 启动调度器
     *
     * <p>创建单线程调度器，以固定速率续约心跳。支持幂等调用。</p>
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "heartbeat-scheduler");
                t.setDaemon(true);
                return t;
            });
            scheduler.scheduleAtFixedRate(
                this::renewHeartbeat,
                0,
                intervalSeconds,
                TimeUnit.SECONDS
            );
            logger.info("HeartbeatScheduler started for instance: {}", instanceId);
        } else {
            logger.debug("HeartbeatScheduler already running for instance: {}", instanceId);
        }
    }

    /**
     * 停止调度器
     *
     * <p>优雅关闭，等待5秒后强制关闭。支持幂等调用。</p>
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (scheduler != null) {
                scheduler.shutdown();
                try {
                    if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                        logger.warn("HeartbeatScheduler did not terminate in time, forcing shutdown");
                        scheduler.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    logger.warn("HeartbeatScheduler shutdown interrupted", e);
                    scheduler.shutdownNow();
                    Thread.currentThread().interrupt();
                }
                logger.info("HeartbeatScheduler stopped for instance: {}", instanceId);
            }
        } else {
            logger.debug("HeartbeatScheduler not running for instance: {}", instanceId);
        }
    }

    /**
     * 续约心跳
     *
     * <p>调用注册表的renew方法，捕获异常并记录日志。</p>
     */
    private void renewHeartbeat() {
        try {
            registry.renew(instanceId);
            logger.debug("Heartbeat renewed for instance: {}", instanceId);
        } catch (Exception e) {
            logger.error("Failed to renew heartbeat for instance: {}", instanceId, e);
        }
    }
}
