package com.otel.gateway.app.connector;

import com.otel.gateway.domain.connector.IConnector;
import com.otel.gateway.domain.model.SignalType;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * Connector factory - manages and finds Connectors.
 * COLA: App layer service
 */
public final class ConnectorFactory {

    private final List<IConnector<?, ?>> connectors;

    public ConnectorFactory(final List<IConnector<?, ?>> connectors) {
        this.connectors = new CopyOnWriteArrayList<>(connectors);
    }

    @SuppressWarnings("unchecked")
    public <IN, OUT> Optional<IConnector<IN, OUT>> find(
            final SignalType inputType, final SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType
                    && c.outputType() == outputType)
            .map(c -> (IConnector<IN, OUT>) c)
            .findFirst();
    }

    public Optional<? extends IConnector<?, ?>> findWildcard(
            final SignalType inputType, final SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType
                    && c.outputType() == outputType)
            .findFirst();
    }

    public List<IConnector<?, ?>> findByInputType(final SignalType inputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType)
            .collect(Collectors.toList());
    }

    public List<IConnector<?, ?>> findByOutputType(
            final SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.outputType() == outputType)
            .collect(Collectors.toList());
    }

    public List<IConnector<?, ?>> getAll() {
        return Collections.unmodifiableList(connectors);
    }
}
