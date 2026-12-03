package io.github.pandeyayushk.jobstream.config;

import java.time.Duration;
import java.util.Objects;

public class RedisConfig {
    public static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(2);
    public static final Duration DEFAULT_COMMAND_TIMEOUT = Duration.ofSeconds(2);
    private final String host;
    private final int port;
    private final String password;
    private final Duration connectTimeout;
    private final Duration commandTimeout;

    public RedisConfig(String host, int port) {
        this(host, port, null);
    }
    public RedisConfig(String host, int port, String password) {
        this(host, port, password, DEFAULT_CONNECT_TIMEOUT, DEFAULT_COMMAND_TIMEOUT);
    }

    public RedisConfig(String host, int port, String password,
                       Duration connectTimeout, Duration commandTimeout) {
        if(host==null||host.isBlank()){
            throw new IllegalArgumentException("Host cannot be null or blank");
        }
        if(port<1||port>65535){
            throw new IllegalArgumentException("Port is outside TCP range");
        }
        validateTimeout(connectTimeout, "Connection timeout");
        validateTimeout(commandTimeout, "Command timeout");
        this.host = host;
        this.port = port;
        this.password = password;
        this.connectTimeout = connectTimeout;
        this.commandTimeout = commandTimeout;
    }

    public int port() {
        return port;
    }

    public String host(){
        return host;
    }

    public String password(){
        return password;
    }

    public Duration connectTimeout() {
        return connectTimeout;
    }

    public Duration commandTimeout() {
        return commandTimeout;
    }

    private static void validateTimeout(Duration timeout, String name) {
        Objects.requireNonNull(timeout, name + " cannot be null");
        if (timeout.isZero() || timeout.isNegative() || timeout.compareTo(Duration.ofMinutes(5)) > 0) {
            throw new IllegalArgumentException(name + " must be between 1 millisecond and 5 minutes");
        }
        try {
            if (timeout.toMillis() < 1) {
                throw new IllegalArgumentException(name + " must be at least 1 millisecond");
            }
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(name + " is too large", e);
        }
    }

    @Override
    public String toString() {
        return "RedisConfig[host=" + host + ", port=" + port + ", password=<redacted>, "
                + "connectTimeout=" + connectTimeout + ", commandTimeout=" + commandTimeout + "]";
    }
}
