package com.otel.gateway.app.exporter;

import java.util.Objects;

public class OTLPGrpcExporterConfig {
    private final String host;
    private final int port;
    private final int timeout;
    private final String unit;

    public OTLPGrpcExporterConfig(String host, int port, int timeout, String unit) {
        if (host == null || host.isEmpty()) {
            throw new IllegalArgumentException("host cannot be null or empty");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port must be between 1 and 65535");
        }
        if (timeout <= 0) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (unit == null || unit.isEmpty()) {
            throw new IllegalArgumentException("unit cannot be null or empty");
        }
        
        this.host = host;
        this.port = port;
        this.timeout = timeout;
        this.unit = unit;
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
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        OTLPGrpcExporterConfig that = (OTLPGrpcExporterConfig) o;
        return port == that.port &&
                timeout == that.timeout &&
                Objects.equals(host, that.host) &&
                Objects.equals(unit, that.unit);
    }

    @Override
    public int hashCode() {
        return Objects.hash(host, port, timeout, unit);
    }

    @Override
    public String toString() {
        return "OTLPGrpcExporterConfig{" +
                "host='" + host + '\'' +
                ", port=" + port +
                ", timeout=" + timeout +
                ", unit='" + unit + '\'' +
                '}';
    }
}
