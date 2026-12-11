package io.relaygate.config;

public enum RoutingStrategy {
    /** Weighted random order (Efraimidis-Spirakis sampling without replacement). */
    WEIGHTED,
    /** Lowest EWMA(time-to-first-token) x (1 + in-flight requests) first. */
    LEAST_LATENCY
}
