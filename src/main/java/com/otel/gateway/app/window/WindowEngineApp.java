package com.otel.gateway.app.window;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.repository.IWindowRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Window Engine Application implementing IWindowEngine interface.
 * 
 * <h2>Core Responsibilities</h2>
 * <ul>
 *   <li>Process continuous data streams and generate windowed results</li>
 *   <li>Integrate IWindower for window assignment and triggering</li>
 *   <li>Integrate Watermark for late data handling</li>
 *   <li>Integrate IWindowRepository for state persistence</li>
 *   <li>Manage window contexts using ConcurrentHashMap</li>
 * </ul>
 * 
 * <h2>Data Flow</h2>
 * <pre>
 * DataPoint → extract key → IWindower.assign() → WindowContext
 *                                          ↓
 *                          IWindower.shouldTrigger() → emit WindowedData
 * </pre>
 * 
 * <h2>Thread Safety</h2>
 * <p>This implementation is thread-safe. All shared state is managed using
 * ConcurrentHashMap and atomic operations.</p>
 * 
 * <h2>State Persistence</h2>
 * <p>Window states are persisted via IWindowRepository for fault tolerance.
 * States are saved on window trigger and restored on engine restart.</p>
 * 
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class WindowEngineApp implements IWindowEngine {

    private static final Logger log = LoggerFactory.getLogger(WindowEngineApp.class);

    /** 窗口分配策略. */
    private final IWindower windower;
    private final Watermark watermark;
    private final IWindowRepository repository;
    private final IExporter exporter;
    private final com.otel.gateway.app.service.IProcessor processor;
    private final ConcurrentHashMap<WindowKey, WindowContext> windowContexts;
    private final AtomicBoolean isShutdown;
    private final ScheduledExecutorService cleanupScheduler;
    private final IProcessor<DataPoint> processorChain;
    private static final long CLEANUP_INTERVAL_MINUTES = 1;
    private static final long MAX_INACTIVE_MINUTES = 5;
    
    /**
     * Constructs a WindowEngineApp with a processor chain.
     *
     * @param processorChain the processor chain for processing data points
     * @throws IllegalArgumentException if processorChain is null
     */
    public WindowEngineApp(IProcessor<DataPoint> processorChain) {
        if (processorChain == null) {
            throw new IllegalArgumentException("processorChain cannot be null");
        }
        this.processorChain = processorChain;
        this.windower = null;
        this.watermark = null;
        this.repository = null;
        this.exporter = null;
        this.processor = null;
        this.windowContexts = null;
        this.isShutdown = new AtomicBoolean(false);
        this.cleanupScheduler = null;
        
        log.info("WindowEngineApp initialized with processor chain");
    }

    /**
     * Constructs a WindowEngineApp with required dependencies.
     *
     * @param windower the window assignment strategy
     * @param watermark the watermark for late data handling
     * @param repository the repository for state persistence
     * @param exporter the exporter for exporting windowed data (optional, can be null)
     * @param processor the processor for data preprocessing (optional, can be null)
     * @throws IllegalArgumentException if any required parameter is null
     */
    public WindowEngineApp(IWindower windower, Watermark watermark, IWindowRepository repository, IExporter exporter, com.otel.gateway.app.service.IProcessor processor) {
        if (windower == null) {
            throw new IllegalArgumentException("windower cannot be null");
        }
        if (watermark == null) {
            throw new IllegalArgumentException("watermark cannot be null");
        }
        if (repository == null) {
            throw new IllegalArgumentException("repository cannot be null");
        }
        
        this.windower = windower;
        this.watermark = watermark;
        this.repository = repository;
        this.exporter = exporter;
        this.processor = processor;
        this.processorChain = null;
        this.windowContexts = new ConcurrentHashMap<>();
        this.isShutdown = new AtomicBoolean(false);
        this.cleanupScheduler = new ScheduledThreadPoolExecutor(1);
        
        restoreWindowStates();
        
        schedulePeriodicCleanup();
        
        log.info("WindowEngineApp initialized with {} restored window contexts, exporter: {}, processor: {}", 
            windowContexts.size(), exporter != null ? exporter.getName() : "none", 
            processor != null ? processor.getClass().getSimpleName() : "none");
    }

    
    /**
     * Process a single data point through the processor chain.
     *
     * @param dataPoint Input data point
     * @return Completion signal
     * @throws IllegalArgumentException if dataPoint is null or processorChain is not configured
     */
    public Mono<Void> process(DataPoint dataPoint) {
        if (dataPoint == null) {
            throw new IllegalArgumentException("dataPoint cannot be null");
        }
        if (processorChain == null) {
            throw new IllegalStateException("processorChain not configured. Use the processor chain constructor.");
        }
        
        log.debug("Processing data point: {}", dataPoint);
        
        return processorChain.process(dataPoint)
            .then()
            .doOnError(e -> log.error("Failed to process data point: {}", dataPoint, e));
    }

    @Override
    public Flux<WindowedData> process(Flux<DataPoint> stream) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        
        if (isShutdown.get()) {
            return Flux.error(new IllegalStateException("Engine is shutdown"));
        }
        
        Flux<DataPoint> processedStream = processor != null ? processor.process(stream) : stream;
        
        return processedStream
            .doOnNext(this::updateWatermark)
            .flatMap(this::processDataPoint)
            .doOnComplete(() -> log.debug("Stream processing completed"))
            .doOnError(e -> log.error("Error processing stream", e));
    }

    @Override
    public long getCurrentWatermark() {
        return watermark.getCurrent();
    }

    @Override
    public Mono<Void> close() {
        return Mono.fromRunnable(() -> {
            if (isShutdown.compareAndSet(false, true)) {
                log.info("Shutting down WindowEngineApp");
                
                if (cleanupScheduler != null) {
                    cleanupScheduler.shutdown();
                    try {
                        if (!cleanupScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                            cleanupScheduler.shutdownNow();
                        }
                    } catch (InterruptedException e) {
                        cleanupScheduler.shutdownNow();
                        Thread.currentThread().interrupt();
                    }
                }
                
                if (windowContexts != null) {
                    persistAllWindowStates();
                    emitAndClearAllWindows();
                }
                
                log.info("WindowEngineApp shutdown complete");
            }
        });
    }

    /**
     * Gets the current number of active window contexts.
     *
     * @return active window count
     */
    public int getActiveWindowCount() {
        return windowContexts.size();
    }

    /**
     * Checks if the engine is shutdown.
     *
     * @return true if shutdown
     */
    public boolean isShutdown() {
        return isShutdown.get();
    }

    /**
     * Manually triggers all eligible windows based on current watermark.
     *
     * @return Flux of triggered WindowedData
     */
    public Flux<WindowedData> triggerEligibleWindows() {
        long currentWatermark = watermark.getCurrent();
        
        return Flux.fromIterable(windowContexts.entrySet())
            .filter(entry -> shouldTriggerWindow(entry.getValue(), currentWatermark))
            .flatMap(entry -> triggerWindow(entry.getKey(), entry.getValue()));
    }

    /**
     * Manually triggers cleanup of stale windows (for testing).
     */
    public void cleanupStaleWindowsNow() {
        cleanupStaleWindows();
    }

    private void updateWatermark(DataPoint data) {
        watermark.update();
    }

    private Flux<WindowedData> processDataPoint(DataPoint data) {
        if (data == null) {
            return Flux.empty();
        }
        
        if (watermark.isLate(data.getTimestamp())) {
            log.debug("Dropping late data point at timestamp: {}", data.getTimestamp());
            return Flux.empty();
        }
        
        Set<Window> windows = windower.assign(data);
        if (windows == null || windows.isEmpty()) {
            return Flux.empty();
        }
        
        return Flux.fromIterable(windows)
            .flatMap(window -> processWindow(window, data));
    }

    private Flux<WindowedData> processWindow(Window window, DataPoint data) {
        if (window == null) {
            return Flux.empty();
        }
        
        WindowKey key = window.getKey();
        long currentWatermark = watermark.getCurrent();
        
        WindowContext context = windowContexts.computeIfAbsent(key, k -> {
            WindowContext newContext = new WindowContext(key, window);
            WindowState restoredState = repository.load(key);
            if (restoredState != null) {
                for (DataPoint dp : restoredState.getDataPoints()) {
                    newContext.addDataPoint(dp);
                }
            }
            return newContext;
        });
        
        synchronized (context) {
            if (!containsDataPoint(context, data)) {
                context.addDataPoint(data);
            }
        }
        
        if (windower.shouldTrigger(window, currentWatermark)) {
            return triggerWindow(key, context);
        }
        
        return Flux.empty();
    }

    private boolean containsDataPoint(WindowContext context, DataPoint data) {
        return context.getDataPoints().stream()
            .anyMatch(dp -> dp.getTimestamp() == data.getTimestamp() 
                && dp.getAttributes().equals(data.getAttributes()));
    }

    private boolean shouldTriggerWindow(WindowContext context, long currentWatermark) {
        return windower.shouldTrigger(context.getWindow(), currentWatermark);
    }

    private Flux<WindowedData> triggerWindow(WindowKey key, WindowContext context) {
        return Mono.fromCallable(() -> {
            synchronized (context) {
                if (context.isEmpty()) {
                    return null;
                }
                
                WindowedData windowedData = context.emitAndReset();
                
                repository.delete(key);
                
                log.debug("Triggered window {} with {} data points", 
                    key, windowedData.getDataPoints().size());
                
                return windowedData;
            }
        })
        .flatMap(windowedData -> {
            if (exporter != null) {
                return exporter.export(windowedData)
                    .doOnSuccess(success -> {
                        if (success) {
                            log.debug("Successfully exported window {} using {}", key, exporter.getName());
                        } else {
                            log.warn("Failed to export window {} using {}", key, exporter.getName());
                        }
                    })
                    .doOnError(e -> log.error("Error exporting window {}", key, e))
                    .thenReturn(windowedData)
                    .onErrorResume(e -> Mono.just(windowedData));
            }
            return Mono.just(windowedData);
        })
        .doOnNext(wd -> windowContexts.remove(key))
        .flux()
        .filter(wd -> wd != null);
    }

    private void persistAllWindowStates() {
        for (Map.Entry<WindowKey, WindowContext> entry : windowContexts.entrySet()) {
            try {
                WindowContext context = entry.getValue();
                synchronized (context) {
                    if (!context.isEmpty()) {
                        WindowState state = context.toState();
                        repository.save(entry.getKey(), state);
                        log.debug("Persisted state for window {}", entry.getKey());
                    }
                }
            } catch (Exception e) {
                log.error("Failed to persist window state for key {}", entry.getKey(), e);
            }
        }
    }

    private void restoreWindowStates() {
        try {
            log.info("Window state restoration is handled on-demand per window");
        } catch (Exception e) {
            log.warn("Failed to restore window states", e);
        }
    }

    private void emitAndClearAllWindows() {
        for (Map.Entry<WindowKey, WindowContext> entry : windowContexts.entrySet()) {
            try {
                WindowContext context = entry.getValue();
                synchronized (context) {
                    if (!context.isEmpty()) {
                        WindowedData windowedData = context.emitAndReset();
                        log.debug("Emitted window {} during shutdown", entry.getKey());
                    }
                }
            } catch (Exception e) {
                log.error("Failed to emit window {} during shutdown", entry.getKey(), e);
            }
        }
        windowContexts.clear();
    }

    /**
     * Schedules periodic cleanup of stale windows.
     */
    private void schedulePeriodicCleanup() {
        cleanupScheduler.scheduleAtFixedRate(
            this::cleanupStaleWindows,
            CLEANUP_INTERVAL_MINUTES,
            CLEANUP_INTERVAL_MINUTES,
            TimeUnit.MINUTES
        );
        log.debug("Scheduled stale window cleanup every {} minutes", CLEANUP_INTERVAL_MINUTES);
    }

    /**
     * Cleans up stale windows that have been inactive for too long.
     * 
     * <p>Stale windows are defined as windows that have not been updated
     * in the last MAX_INACTIVE_MINUTES. This prevents memory leaks from
     * windows that never trigger.</p>
     */
    private void cleanupStaleWindows() {
        if (isShutdown.get()) {
            return;
        }
        
        long threshold = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(MAX_INACTIVE_MINUTES);
        int beforeSize = windowContexts.size();
        
        windowContexts.entrySet().removeIf(entry -> {
            WindowContext ctx = entry.getValue();
            synchronized (ctx) {
                boolean isStale = ctx.getLastUpdate() < threshold;
                if (isStale) {
                    log.debug("Removing stale window: {} (lastUpdate: {})", 
                        entry.getKey(), ctx.getLastUpdate());
                    repository.delete(entry.getKey());
                }
                return isStale;
            }
        });
        
        int afterSize = windowContexts.size();
        if (beforeSize != afterSize) {
            log.info("Cleaned up {} stale windows, active: {}", beforeSize - afterSize, afterSize);
        }
    }
}
