package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内存限制处理器.
 * 当内存使用超过限制时丢弃数据.
 *
 * @param <T> 处理的数据类型
 */
public final class MemoryLimiterProcessor<T> {

    /** 字节转MiB的除数. */
    private static final long BYTES_PER_MIB = 1024L * 1024L;

    /** 日志记录器. */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(MemoryLimiterProcessor.class);

    /** 内存管理Bean. */
    private static final MemoryMXBean MEMORY_BEAN =
            ManagementFactory.getMemoryMXBean();

    /** 内存限制 MiB. */
    private final long memoryLimitMiB;

    /** 软限制 MiB. */
    private final long softLimitMiB;

    /** 检查间隔毫秒. */
    private final long checkIntervalMs;

    /** 上次检查时间. */
    private final AtomicLong lastCheckTime = new AtomicLong(0);

    /** 是否超过软限制. */
    private final AtomicBoolean aboveSoftLimit = new AtomicBoolean(false);

    /**
     * 构造内存限制处理器.
     * @param limitMiB 内存限制 MiB
     * @param softMiB 软限制 MiB
     * @param intervalMs 检查间隔毫秒
     */
    public MemoryLimiterProcessor(final long limitMiB, final long softMiB,
            final long intervalMs) {
        if (limitMiB <= 0) {
            throw new IllegalArgumentException(
                    "memoryLimitMiB must be positive");
        }
        this.memoryLimitMiB = limitMiB;
        this.softLimitMiB = Math.min(softMiB, limitMiB);
        this.checkIntervalMs = intervalMs;
    }

    /**
     * 处理数据.
     * @param input 输入数据
     * @return 处理结果，内存超限返回空
     */
    public Mono<T> process(final T input) {
        if (shouldCheckMemory()) {
            long usedMiB = getUsedMemoryMiB();

            if (usedMiB > memoryLimitMiB) {
                LOGGER.warn("Memory limit exceeded: {} MiB > {} MiB, "
                        + "dropping data", usedMiB, memoryLimitMiB);
                return Mono.empty();
            }

            if (usedMiB > softLimitMiB
                    && aboveSoftLimit.compareAndSet(false, true)) {
                LOGGER.warn("Memory above soft limit: {} MiB > {} MiB",
                        usedMiB, softLimitMiB);
            } else if (usedMiB <= softLimitMiB) {
                aboveSoftLimit.set(false);
            }
        }

        return Mono.justOrEmpty(input);
    }

    /**
     * 判断是否应该检查内存.
     * @return 是否检查
     */
    private boolean shouldCheckMemory() {
        long now = System.currentTimeMillis();
        long last = lastCheckTime.get();
        if (now - last >= checkIntervalMs) {
            return lastCheckTime.compareAndSet(last, now);
        }
        return false;
    }

    /**
     * 获取已使用内存 MiB.
     * @return 已使用内存 MiB
     */
    public long getUsedMemoryMiB() {
        long usedBytes = MEMORY_BEAN.getHeapMemoryUsage().getUsed();
        return usedBytes / BYTES_PER_MIB;
    }

    /**
     * 获取内存限制 MiB.
     * @return 内存限制 MiB
     */
    public long getMemoryLimitMiB() {
        return memoryLimitMiB;
    }
}
