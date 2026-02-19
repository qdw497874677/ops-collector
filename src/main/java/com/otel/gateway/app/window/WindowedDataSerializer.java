package com.otel.gateway.app.window;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.otel.gateway.domain.model.WindowedData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * WindowedData serializer.
 *
 * <p>Serializes windowed data to bytes for persistence.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowedDataSerializer {
    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
            WindowedDataSerializer.class);
    /** JSON mapper. */
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .registerModule(new Jdk8Module())
            .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);

    private WindowedDataSerializer() {
    }

    /**
     * Serializes windowed data to byte array.
     *
     * @param windowed windowed data
     * @return byte array
     * @throws IllegalArgumentException if windowed is null
     * @throws RuntimeException if serialization fails
     */
    public static byte[] serialize(final WindowedData windowed) {
        if (windowed == null) {
            throw new IllegalArgumentException("WindowedData cannot be null");
        }

        try {
            return OBJECT_MAPPER.writeValueAsBytes(windowed);
        } catch (IOException e) {
            LOGGER.error("Failed to serialize WindowedData: {}",
                    windowed.getKey(), e);
            throw new RuntimeException("Serialization failed", e);
        }
    }

    /**
     * Deserializes windowed data from byte array.
     *
     * @param data byte array
     * @return windowed data, returns null if data is null or empty
     * @throws RuntimeException if deserialization fails
     */
    public static WindowedData deserialize(final byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }

        try {
            return OBJECT_MAPPER.readValue(data, WindowedData.class);
        } catch (IOException e) {
            LOGGER.error("Failed to deserialize WindowedData", e);
            throw new RuntimeException("Deserialization failed", e);
        }
    }
}
