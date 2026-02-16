package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IReliableWAL;
import com.otel.gateway.infra.event.EventBus;
import com.otel.gateway.infra.event.PersistSuccessEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * WAL 事件订阅器 - 订阅持久化成功事件，执行 ACK
 * 位置: infra/wal/ReliableWALSubscriber.java
 */
@Component
public class ReliableWALSubscriber {

    private static final Logger log = LoggerFactory.getLogger(ReliableWALSubscriber.class);

    private final IReliableWAL wal;

    public ReliableWALSubscriber(EventBus eventBus, IReliableWAL wal) {
        this.wal = wal;
        eventBus.subscribe(PersistSuccessEvent.class, this::handleEvent);
        log.info("ReliableWALSubscriber registered");
    }

    private void handleEvent(PersistSuccessEvent event) {
        boolean success = wal.ack(event.getPartitionId(), event.getRawData());
        if (!success) {
            log.warn("Ack returned false for partition={}, message may have been recovered",
                     event.getPartitionId());
        }
    }
}
