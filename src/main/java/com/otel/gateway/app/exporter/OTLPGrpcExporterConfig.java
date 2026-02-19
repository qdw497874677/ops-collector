package com.otel.gateway.app.exporter;

import java.util.Objects;

/**
 * OTLP gRPC Exporter configuration.
 * Uses Builder pattern for immutability and thread safety.
 */
public final class OTLPGrpcExporterConfig {
    /** 默认OTLP gRPC端口. */
    private static final int DEFAULT_PORT = 4317;
    /** 默认超时时间. */
    private static final int DEFAULT_TIMEOUT = 30;

    /** 主机地址. */
    private final String host;
    /** 端口. */
    private final int port;
    /** 超时时间. */
    private final int timeout;
    /** 超时单位. */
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

    /**
     * 获取主机地址.
     * @return 主机地址
     */
    public String getHost() {
        return host;
    }

    /**
     * 获取端口.
     * @return 端口
     */
    public int getPort() {
        return port;
    }

    /**
     * 获取超时时间.
     * @return 超时时间
     */
    public int getTimeout() {
        return timeout;
    }

    /**
     * 获取超时单位.
     * @return 超时单位
     */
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
        final OTLPGrpcExporterConfig that = (OTLPGrpcExporterConfig) o;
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
        /** 主机地址. */
        private String host = "localhost";
        /** 端口. */
        private int port = DEFAULT_PORT;
        /** 超时时间. */
        private int timeout = DEFAULT_TIMEOUT;
        /** 超时单位. */
        private String unit = "SECONDS";

        /**
         * 设置主机地址.
         * @param h 主机地址
         * @return this
         */
        public Builder host(final String h) {
            this.host = h;
            return this;
        }

        /**
         * 设置端口.
         * @param p 端口
         * @return this
         */
        public Builder port(final int p) {
            this.port = p;
            return this;
        }

        /**
         * 设置超时时间.
         * @param t 超时时间
         * @return this
         */
        public Builder timeout(final int t) {
            this.timeout = t;
            return this;
        }

        /**
         * 设置超时单位.
         * @param u 超时单位
         * @return this
         */
        public Builder unit(final String u) {
            this.unit = u;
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
