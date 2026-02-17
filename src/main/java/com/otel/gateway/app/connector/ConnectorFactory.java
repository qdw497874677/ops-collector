package com.otel.gateway.app.connector;

import com.otel.gateway.domain.connector.IConnector;
import com.otel.gateway.domain.model.SignalType;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * Connector 工厂类 - 管理和查找 Connector
 * COLA: App 层服务
 */
@Component
public class ConnectorFactory {

    private final List<IConnector<?, ?>> connectors;

    public ConnectorFactory(List<IConnector<?, ?>> connectors) {
        this.connectors = new CopyOnWriteArrayList<>(connectors);
    }

    @SuppressWarnings("unchecked")
    public <IN, OUT> Optional<IConnector<IN, OUT>> find(SignalType inputType, SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType && c.outputType() == outputType)
            .map(c -> (IConnector<IN, OUT>) c)
            .findFirst();
    }

    public Optional<? extends IConnector<?, ?>> findWildcard(SignalType inputType, SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType && c.outputType() == outputType)
            .findFirst();
    }

    public List<IConnector<?, ?>> findByInputType(SignalType inputType) {
        return connectors.stream()
            .filter(c -> c.inputType() == inputType)
            .collect(Collectors.toList());
    }

    public List<IConnector<?, ?>> findByOutputType(SignalType outputType) {
        return connectors.stream()
            .filter(c -> c.outputType() == outputType)
            .collect(Collectors.toList());
    }

    public List<IConnector<?, ?>> getAll() {
        return Collections.unmodifiableList(connectors);
    }
}
