package io.relaygate.auth;

import io.relaygate.ratelimit.Limits;

public record Tenant(String id, Limits limits) {
}
