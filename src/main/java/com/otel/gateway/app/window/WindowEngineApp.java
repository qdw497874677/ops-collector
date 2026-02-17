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
 * DataPoint -&gt; extract key -&gt; IWindower.assign() -&gt; WindowContext
 *                                          |
 *                          IWindower.shouldTrigger() -&gt; emit WindowedData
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
public final class WindowEngineApp implements IWindowEngine {

    /** Logger instance. */
    private static final Logger LOG =
        LoggerFactory.getLogger(WindowEngineApp.class);

    /** Cleanup interval in minutes. */
    private static final long CLEANUP_INTERVAL_MINUTES = 1;

    /** Maximum inactive time before window is considered stale. */
    private static final long MAX_INACTIVE_MINUTES = 5;

    /** Shutdown timeout in seconds. */
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5;

    /** Window assignment strategy. */
    private final IWindower windower;

    /** Watermark for late data handling. */
    private final Watermark watermark;

    /** Repository for state persistence. */
    private final IWindowRepository repository;

    /** Exporter for windowed data (optional). */
    private final IExporter exporter;

    /** Processor for data preprocessing (optional). */
    private final com.otel.gateway.app.service.IProcessor processor;

    /** Active window contexts indexed by key. */
    private final ConcurrentHashMap<WindowKey, WindowContext> windowContexts;

    /** 窗口去重集合，用于O(1)查重. */
    private final ConcurrentHashMap<WindowKey, Set<String>> windowDeduplication;

    /** Shutdown flag. */
    private final AtomicBoolean isShutdown;

    /** Scheduler for periodic cleanup. */
    private final ScheduledExecutorService cleanupScheduler;

    /** Processor chain for single-point processing mode. */
    private final IProcessor<DataPoint> processorChain;

    /**
     * Constructs a WindowEngineApp with a processor chain.
     *
     * @param chain the processor chain for processing data points
     * @throws IllegalArgumentException if chain is null
     */
    public WindowEngineApp(final IProcessor<DataPoint> chain) {
        if (chain == null) {
            throw new IllegalArgumentException("processorChain cannot be null");
        }
        this.processorChain = chain;
        this.windower = null;
        this.watermark = null;
        this.repository = new InMemoryWindowRepository();
        this.exporter = null;
        this.processor = null;
        this.windowContexts = new ConcurrentHashMap<>();
        this.windowDeduplication = new ConcurrentHashMap<>();
        this.isShutdown = new AtomicBoolean(false);
        this.cleanupScheduler = new ScheduledThreadPoolExecutor(1);

        schedulePeriodicCleanup();

        LOG.info("WindowEngineApp initialized with processor chain");
    }

    /**
     * Constructs a WindowEngineApp with required dependencies.
     *
     * @param win the window assignment strategy
     * @param wm the watermark for late data handling
     * @param repo the repository for state persistence
     * @param exp the exporter for exporting windowed data (optional)
     * @param proc the processor for data preprocessing (optional)
     * @throws IllegalArgumentException if any required parameter is null
     */
    public WindowEngineApp(final IWindower win,
                           final Watermark wm,
                           final IWindowRepository repo,
                           final IExporter exp,
                           final com.otel.gateway.app.service.IProcessor proc) {
        if (win == null) {
            throw new IllegalArgumentException("windower cannot be null");
        }
        if (wm == null) {
            throw new IllegalArgumentException("watermark cannot be null");
        }
        if (repo == null) {
            throw new IllegalArgumentException("repository cannot be null");
        }

        this.windower = win;
        this.watermark = wm;
        this.repository = repo;
        this.exporter = exp;
        this.processor = proc;
        this.processorChain = null;
        this.windowContexts = new ConcurrentHashMap<>();
        this.windowDeduplication = new ConcurrentHashMap<>();
        this.isShutdown = new AtomicBoolean(false);
        this.cleanupScheduler = new ScheduledThreadPoolExecutor(1);

        restoreWindowStates();

        schedulePeriodicCleanup();

        LOG.info("WindowEngineApp initialized with {} restored window "
            + "contexts, exporter: {}, processor: {}",
            windowContexts.size(),
            exp != null ? exp.getName() : "none",
            proc != null ? proc.getClass().getSimpleName() : "none");
    }

    /**
     * Process a single data point through the processor chain.
     *
     * @param dataPoint Input data point
     * @return Completion signal
     * @throws IllegalArgumentException if dataPoint is null
     * @throws IllegalStateException if processorChain is not configured
     */
    public Mono<Void> process(final DataPoint dataPoint) {
        if (dataPoint == null) {
            throw new IllegalArgumentException("dataPoint cannot be null");
        }
        if (processorChain == null) {
            throw new IllegalStateException(
                "processorChain not configured. Use processor chain ctor.");
        }

        LOG.debug("Processing data point: {}", dataPoint);

        return processorChain.process(dataPoint)
            .then()
            .doOnError(e -> LOG.error("Failed to process: {}", dataPoint, e));
    }

    @Override
    public Flux<WindowedData> process(final Flux<DataPoint> stream) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }

        if (isShutdown.get()) {
            return Flux.error(new IllegalStateException("Engine is shutdown"));
        }

        Flux<DataPoint> processedStream = stream;
        if (processor != null) {
            processedStream = processor.process(stream);
        }

        return processedStream
            .doOnNext(this::updateWatermark)
            .flatMap(this::processDataPoint)
            .doOnComplete(() -> LOG.debug("Stream processing completed"))
            .doOnError(e -> LOG.error("Error processing stream", e));
    }

    @Override
    public long getCurrentWatermark() {
        return watermark.getCurrent();
    }

    @Override
    public Mono<Void> close() {
        return Mono.fromRunnable(() -> {
            if (isShutdown.compareAndSet(false, true)) {
                LOG.info("Shutting down WindowEngineApp");

                if (cleanupScheduler != null) {
                    cleanupScheduler.shutdown();
                    try {
                        if (!cleanupScheduler.awaitTermination(
                            SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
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

                LOG.info("WindowEngineApp shutdown complete");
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
            .filter(entry -> shouldTriggerWindow(entry.getValue(),
                currentWatermark))
            .flatMap(entry -> triggerWindow(entry.getKey(), entry.getValue()));
    }

    /**
     * Manually triggers cleanup of stale windows (for testing).
     */
    public void cleanupStaleWindowsNow() {
        cleanupStaleWindows();
    }

    private void updateWatermark(final DataPoint data) {
        watermark.update();
    }

    private Flux<WindowedData> processDataPoint(final DataPoint data) {
        if (data == null) {
            return Flux.empty();
        }

        if (watermark.isLate(data.getTimestamp())) {
            LOG.debug("Dropping late data point at timestamp: {}",
                data.getTimestamp());
            return Flux.empty();
        }

        Set<Window> windows = windower.assign(data);
        if (windows == null || windows.isEmpty()) {
            return Flux.empty();
        }

        return Flux.fromIterable(windows)
            .flatMap(window -> processWindow(window, data));
    }

    private Flux<WindowedData> processWindow(final Window window,
                                             final DataPoint data) {
        if (window == null) {
            return Flux.empty();
        }

        WindowKey key = window.getKey();
        long currentWatermark = watermark.getCurrent();

        WindowContext context = windowContexts.computeIfAbsent(key, k -> {
            WindowContext newContext = new WindowContext(k, window);
            WindowState restoredState = repository.load(k);
            if (restoredState != null) {
                for (DataPoint dp : restoredState.getDataPoints()) {
                    newContext.addDataPoint(dp);
                }
            }
            return newContext;
        });

        synchronized (context) {
            if (!containsDataPoint(context, data, key)) {
                context.addDataPoint(data);
            }
        }

        if (windower.shouldTrigger(window, currentWatermark)) {
            return triggerWindow(key, context);
        }

        return Flux.empty();
    }

    private boolean containsDataPoint(final WindowContext context,
                                      final DataPoint data,
                                      final WindowKey key) {
        final String dedupKey = data.getTimestamp() + ":"
            + data.getAttributes().hashCode();
        final Set<String> dedupSet = windowDeduplication.computeIfAbsent(
            key, k -> ConcurrentHashMap.newKeySet());
        return !dedupSet.add(dedupKey);
    }

    private boolean shouldTriggerWindow(final WindowContext context,
                                        final long currentWatermark) {
        return windower.shouldTrigger(context.getWindow(), currentWatermark);
    }

    private Flux<WindowedData> triggerWindow(final WindowKey key,
                                             final WindowContext context) {
        return Mono.fromCallable(() -> {
            synchronized (context) {
                if (context.isEmpty()) {
                    return null;
                }

                WindowedData windowedData = context.emitAndReset();

                repository.delete(key);

                LOG.debug("Triggered window {} with {} data points",
                    key, windowedData.getDataPoints().size());

                return windowedData;
            }
        })
        .flatMap(windowedData -> {
            if (exporter != null) {
                return exporter.export(windowedData)
                    .doOnSuccess(success -> {
                        if (success) {
                            LOG.debug("Exported window {} via {}",
                                key, exporter.getName());
                        } else {
                            LOG.warn("Failed export window {} via {}",
                                key, exporter.getName());
                        }
                    })
                    .doOnError(e -> LOG.error("Export error: {}", key, e))
                    .thenReturn(windowedData)
                    .onErrorResume(e -> Mono.just(windowedData));
            }
            return Mono.just(windowedData);
        })
        .doOnNext(wd -> {
                windowContexts.remove(key);
                windowDeduplication.remove(key);
            })
        .flux()
        .filter(wd -> wd != null);
    }

    private void persistAllWindowStates() {
        for (Map.Entry<WindowKey, WindowContext> entry
            : windowContexts.entrySet()) {
            try {
                WindowContext context = entry.getValue();
                synchronized (context) {
                    if (!context.isEmpty()) {
                        WindowState state = context.toState();
                        repository.save(entry.getKey(), state);
                        LOG.debug("Persisted state for window {}",
                            entry.getKey());
                    }
                }
            } catch (Exception e) {
                LOG.error("Failed to persist window state for key {}",
                    entry.getKey(), e);
            }
        }
    }

    private void restoreWindowStates() {
        try {
            LOG.info("Window state restoration is handled on-demand");
        } catch (Exception e) {
            LOG.warn("Failed to restore window states", e);
        }
    }

    private void emitAndClearAllWindows() {
        for (Map.Entry<WindowKey, WindowContext> entry
            : windowContexts.entrySet()) {
            try {
                WindowContext context = entry.getValue();
                synchronized (context) {
                    if (!context.isEmpty()) {
                        context.emitAndReset();
                        LOG.debug("Emitted window {} during shutdown",
                            entry.getKey());
                    }
                }
            } catch (Exception e) {
                LOG.error("Failed to emit window {} during shutdown",
                    entry.getKey(), e);
            }
        }
        windowContexts.clear();
    }

    private void schedulePeriodicCleanup() {
        cleanupScheduler.scheduleAtFixedRate(
            this::cleanupStaleWindows,
            CLEANUP_INTERVAL_MINUTES,
            CLEANUP_INTERVAL_MINUTES,
            TimeUnit.MINUTES
        );
        LOG.debug("Scheduled stale window cleanup every {} minutes",
            CLEANUP_INTERVAL_MINUTES);
    }

    private void cleanupStaleWindows() {
        if (isShutdown.get()) {
            return;
        }

        long threshold = System.currentTimeMillis()
            - TimeUnit.MINUTES.toMillis(MAX_INACTIVE_MINUTES);
        int beforeSize = windowContexts.size();

        windowContexts.entrySet().removeIf(entry -> {
            WindowContext ctx = entry.getValue();
            synchronized (ctx) {
                boolean isStale = ctx.getLastUpdate() < threshold;
                if (isStale) {
                    LOG.debug("Removing stale window: {} (lastUpdate: {})",
                        entry.getKey(), ctx.getLastUpdate());
                    repository.delete(entry.getKey());
                    windowDeduplication.remove(entry.getKey());
                }
                return isStale;
            }
        });

        int afterSize = windowContexts.size();
        if (beforeSize != afterSize) {
            LOG.info("Cleaned up {} stale windows, active: {}",
                beforeSize - afterSize, afterSize);
        }
    }

    /**
     * In-memory implementation of IWindowRepository for processor chain mode.
     */
    private static final class InMemoryWindowRepository
        implements IWindowRepository {

        /** Storage for window states. */
        private final ConcurrentHashMap<WindowKey, WindowState> storage;

        /**
         * Constructs an empty in-memory repository.
         */
        InMemoryWindowRepository() {
            this.storage = new ConcurrentHashMap<>();
        }

        @Override
        public void save(final WindowKey key, final WindowState state) {
            storage.put(key, state);
        }

        @Override
        public WindowState load(final WindowKey key) {
            return storage.get(key);
        }

        @Override
        public void delete(final WindowKey key) {
            storage.remove(key);
        }
    }
}
