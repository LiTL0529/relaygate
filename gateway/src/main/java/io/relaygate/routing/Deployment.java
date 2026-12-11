package io.relaygate.routing;

/** One concrete upstream target behind a model alias: provider + upstream model name + weight. */
public record Deployment(String id, String alias, String providerId, String model, int weight) {
}
