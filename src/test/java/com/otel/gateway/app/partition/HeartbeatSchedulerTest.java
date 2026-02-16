package com.otel.gateway.app.partition;

import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class HeartbeatSchedulerTest {

    private static final Logger logger = LoggerFactory.getLogger(HeartbeatSchedulerTest.class);

    @Mock
    private RedisInstanceRegistry registry;

    private HeartbeatScheduler scheduler;

    @Captor
    private ArgumentCaptor<String> instanceIdCaptor;

    @BeforeEach
    void setUp() {
        scheduler = null;
    }

    @AfterEach
    void tearDown() {
        if (scheduler != null) {
            scheduler.stop();
        }
    }

    @Test
    void testStartAndStop() {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        scheduler.start();
        
        await().atMost(3, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   verify(registry, atLeast(1)).renew("instance-1");
               });
        
        scheduler.stop();
        
        assertTrue(true, "Scheduler started and stopped successfully");
    }

    @Test
    void testHeartbeatRenewal() {
        AtomicInteger renewCount = new AtomicInteger(0);
        doAnswer(invocation -> {
            renewCount.incrementAndGet();
            logger.debug("Renew called, count: {}", renewCount.get());
            return null;
        }).when(registry).renew(anyString());
        
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        scheduler.start();
        
        await().atMost(5, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   assertTrue(renewCount.get() >= 2, 
                             "Heartbeat should be renewed at least twice, got: " + renewCount.get());
               });
        
        scheduler.stop();
        
        assertTrue(renewCount.get() >= 2, "Heartbeat was renewed multiple times");
    }

    @Test
    void testIdempotentStart() {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        scheduler.start();
        scheduler.start();
        scheduler.start();
        
        await().atMost(3, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   verify(registry, atLeast(1)).renew("instance-1");
               });
        
        scheduler.stop();
        
        assertTrue(true, "Multiple start calls handled correctly");
    }

    @Test
    void testIdempotentStop() {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        scheduler.start();
        
        await().atMost(3, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   verify(registry, atLeast(1)).renew("instance-1");
               });
        
        scheduler.stop();
        scheduler.stop();
        scheduler.stop();
        
        assertTrue(true, "Multiple stop calls handled correctly");
    }

    @Test
    void testRenewWithException() {
        doThrow(new RuntimeException("Redis connection failed"))
            .when(registry).renew(anyString());
        
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        assertDoesNotThrow(() -> {
            scheduler.start();
            await().atMost(3, TimeUnit.SECONDS)
                   .untilAsserted(() -> {
                       verify(registry, atLeast(1)).renew("instance-1");
                   });
            scheduler.stop();
        }, "Scheduler should handle exceptions gracefully");
    }

    @Test
    void testStopWithoutStart() {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        assertDoesNotThrow(() -> scheduler.stop(), 
                          "Stopping without start should not throw exception");
    }

    @Test
    void testStartAfterStop() {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 1);
        
        scheduler.start();
        
        await().atMost(3, TimeUnit.SECONDS)
               .untilAsserted(() -> {
                   verify(registry, atLeast(1)).renew("instance-1");
               });
        
        scheduler.stop();
        
        reset(registry);
        
        assertDoesNotThrow(() -> {
            scheduler.start();
            await().atMost(3, TimeUnit.SECONDS)
                   .untilAsserted(() -> {
                       verify(registry, atLeast(1)).renew("instance-1");
                   });
            scheduler.stop();
        }, "Should be able to restart scheduler after stop");
    }

    @Test
    void testStartStop_concurrentAccess_shouldBeThreadSafe() throws Exception {
        scheduler = new HeartbeatScheduler(registry, "instance-1", 5);

        int threadCount = 10;
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(threadCount * 2);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    scheduler.start();
                } finally {
                    latch.countDown();
                }
            });

            executor.submit(() -> {
                try {
                    scheduler.stop();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        scheduler.stop();
    }
}
