package io.relaygate.auth;

import io.relaygate.config.RelayGateProperties;
import io.relaygate.ratelimit.Limits;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;

/** Resolves API keys to tenants. Keys are held as SHA-256 digests, never in plain text. */
@Component
public class ApiKeyRegistry {
    private final Map<String, Tenant> byKeyHash = new HashMap<>();

    public ApiKeyRegistry(RelayGateProperties props) {
        for (RelayGateProperties.TenantProps t : props.tenants()) {
            Tenant tenant = new Tenant(t.id(), new Limits(t.tpm(), t.rpm()));
            for (String key : t.keys()) {
                if (byKeyHash.put(sha256(key), tenant) != null) {
                    throw new IllegalStateException("API key configured for more than one tenant");
                }
            }
        }
    }

    public Optional<Tenant> resolve(String apiKey) {
        if (apiKey == null || apiKey.isBlank()) return Optional.empty();
        return Optional.ofNullable(byKeyHash.get(sha256(apiKey)));
    }

    static String sha256(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
