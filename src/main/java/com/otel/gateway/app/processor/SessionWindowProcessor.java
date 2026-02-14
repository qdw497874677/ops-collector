package com.otel.gateway.app.processor;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.Set;

/**
 * Session window processor, implements IProcessor interface
 *
 * <p>Adapts the existing IWindower (SessionWindower) to the IProcessor interface.
 * The SessionWindower's A+B→C window aggregation logic remains completely unchanged.</p>
 *
 * <p>This class is a lightweight adapter - actual window computation logic is delegated to IWindower.</p>
 */
public class SessionWindowProcessor implements IProcessor<DataPoint> {

    private static final Logger logger = LoggerFactory.getLogger(SessionWindowProcessor.class);

    private final IWindower windower;

    /**
     * Create session window processor
     *
     * @param windower Window calculator
     * @throws IllegalArgumentException if windower is null
     */
    public SessionWindowProcessor(IWindower windower) {
        if (windower == null) {
            throw new IllegalArgumentException("windower cannot be null");
        }
        this.windower = windower;
    }

    /**
     * Process data point, compute window
     *
     * <p>Calls IWindower.assign() for window computation, preserving the original
     * A+B→C state machine logic.</p>
     *
     * @param input Input data point
     * @return Processed data point (with window information)
     */
    @Override
    public Mono<DataPoint> process(DataPoint input) {
        logger.debug("Processing data point: {}", input);
        
        return Mono.fromCallable(() -> windower.assign(input))
            .doOnNext(windows -> logger.debug("Assigned {} windows for data point", windows.size()))
            .map(windows -> input)
            .doOnError(e -> logger.error("Failed to assign windows for data point: {}", input, e));
    }

    @Override
    public Capabilities getCapabilities() {
        return new Capabilities(false);
    }
}
