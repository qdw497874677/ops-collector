package com.otel.gateway.app.exporter;

import java.util.Objects;

/**
 * OTLP gRPC Exporter configuration.
 * Uses Builder pattern for immutability and thread safety.
 */
public final class OTLPGrpcExporterConfig {

    private final String host;
    private final int port;
    private final int timeout;
    private final String unit;

    private OTLPGrpcExporterConfig(final Builder builder) {
        this.host = builder.host;
        this.port = builder.port;
        this.timeout = builder.timeout;
        this.unit = builder.unit;
    }

    /**
     * Creates a new Builder instance.
     * @return new Builder
     */
    public static Builder builder() {
        return new Builder();
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public int getTimeout() {
        return timeout;
    }

    public String getUnit() {
        return unit;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        OTLPGrpcExporterConfig that = (OTLPGrpcExporterConfig) o;
        return port == that.port
                && timeout == that.timeout
                && Objects.equals(host, that.host)
                && Objects.equals(unit, that.unit);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port, timeout, unit);
    }

    @Override
    public String toString() {
        return "OTLPGrpcExporterConfig{"
                + "host='" + host + '\''
                + ", port=" + port
                + ", timeout=" + timeout
                + ", unit='" + unit + '\''
                + '}';
    }

    /**
     * Builder for OTLPGrpcExporterConfig.
     */
    public static final class Builder {

        private String host = "localhost";
        private int port = 4317;
        private int timeout = 30;
        private String unit = "SECONDS";

        public Builder host(final String host) {
            this.host = host;
            return this;
        }

        public Builder port(final int port) {
            this.port = port;
            return this;
        }

        public Builder timeout(final int timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder unit(final String unit) {
            this.unit = unit;
            return this;
        }

        /**
         * Builds the config instance.
         * @return new OTLPGrpcExporterConfig
         */
        public OTLPGrpcExporterConfig build() {
            if (host == null || host.isEmpty()) {
                throw new IllegalArgumentException(
                        "host cannot be null or empty");
            }
            if (port <= 0 || port > 65535) {
                throw new IllegalArgumentException(
                        "port must be between 1 and 65535");
            }
            if (timeout <= 0) {
                throw new IllegalArgumentException(
                        "timeout must be positive");
            }
            if (unit == null || unit.isEmpty()) {
                throw new IllegalArgumentException(
                        "unit cannot be null or empty");
            }
            return new OTLPGrpcExporterConfig(this);
        }
    }
}
