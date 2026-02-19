package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IReliableWAL;
import com.otel.gateway.infra.event.EventBus;
import com.otel.gateway.infra.event.PersistSuccessEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * WAL 事件订阅器.
 *
 * <p>订阅持久化成功事件，执行 ACK。</p>
 */
public final class ReliableWALSubscriber {

    /** Logger. */
    private static final Logger LOGGER =
        LoggerFactory.getLogger(ReliableWALSubscriber.class);

    /** Reliable WAL. */
    private final IReliableWAL wal;

    /**
     * Constructor.
     *
     * @param eventBus event bus
     * @param wal reliable WAL
     */
    public ReliableWALSubscriber(
            final EventBus eventBus,
            final IReliableWAL wal) {
        this.wal = wal;
        eventBus.subscribe(PersistSuccessEvent.class, this::handleEvent);
        LOGGER.info("ReliableWALSubscriber registered");
    }

    /**
     * Handle persist success event.
     *
     * @param event persist success event
     */
    private void handleEvent(final PersistSuccessEvent event) {
        boolean success = wal.ack(event.getPartitionId(), event.getRawData());
        if (!success) {
            LOGGER.warn(
                "Ack returned false for partition={}, "
                    + "message may have been recovered",
                event.getPartitionId());
        }
    }
}
