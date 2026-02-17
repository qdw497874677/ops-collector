package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class MemoryLimiterProcessor<T> {

    private static final Logger logger = LoggerFactory.getLogger(MemoryLimiterProcessor.class);
    private static final MemoryMXBean MEMORY_BEAN = ManagementFactory.getMemoryMXBean();

    private final long memoryLimitMiB;
    private final long softLimitMiB;
    private final long checkIntervalMs;
    private final AtomicLong lastCheckTime = new AtomicLong(0);
    private final AtomicBoolean aboveSoftLimit = new AtomicBoolean(false);

    public MemoryLimiterProcessor(long memoryLimitMiB, long softLimitMiB, long checkIntervalMs) {
        if (memoryLimitMiB <= 0) {
            throw new IllegalArgumentException("memoryLimitMiB must be positive");
        }
        this.memoryLimitMiB = memoryLimitMiB;
        this.softLimitMiB = Math.min(softLimitMiB, memoryLimitMiB);
        this.checkIntervalMs = checkIntervalMs;
    }

    public Mono<T> process(T input) {
        if (shouldCheckMemory()) {
            long usedMiB = getUsedMemoryMiB();
            
            if (usedMiB > memoryLimitMiB) {
                logger.warn("Memory limit exceeded: {} MiB > {} MiB, dropping data", 
                    usedMiB, memoryLimitMiB);
                return Mono.empty();
            }
            
            if (usedMiB > softLimitMiB && aboveSoftLimit.compareAndSet(false, true)) {
                logger.warn("Memory above soft limit: {} MiB > {} MiB", usedMiB, softLimitMiB);
            } else if (usedMiB <= softLimitMiB) {
                aboveSoftLimit.set(false);
            }
        }
        
        return Mono.justOrEmpty(input);
    }

    private boolean shouldCheckMemory() {
        long now = System.currentTimeMillis();
        long last = lastCheckTime.get();
        if (now - last >= checkIntervalMs) {
            return lastCheckTime.compareAndSet(last, now);
        }
        return false;
    }

    public long getUsedMemoryMiB() {
        long usedBytes = MEMORY_BEAN.getHeapMemoryUsage().getUsed();
        return usedBytes / (1024 * 1024);
    }

    public long getMemoryLimitMiB() {
        return memoryLimitMiB;
    }
}
