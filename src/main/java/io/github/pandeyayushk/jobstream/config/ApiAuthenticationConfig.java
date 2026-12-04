package io.github.pandeyayushk.jobstream.config;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;

/** Immutable API bearer-token configuration that retains only a fixed-length digest. */
public final class ApiAuthenticationConfig {
    private static final ApiAuthenticationConfig DISABLED = new ApiAuthenticationConfig(null);
    private final byte[] tokenDigest;

    private ApiAuthenticationConfig(byte[] tokenDigest) {
        this.tokenDigest = tokenDigest == null ? null : tokenDigest.clone();
    }

    public static ApiAuthenticationConfig disabled() {
        return DISABLED;
    }

    public static ApiAuthenticationConfig bearerToken(String token) {
        Objects.requireNonNull(token, "API authentication token cannot be null");
        if (token.isBlank() || !isBearerToken(token)) {
            throw new IllegalArgumentException("JOBSTREAM_API_AUTH_TOKEN must be a nonempty bearer token");
        }
        return new ApiAuthenticationConfig(digest(token));
    }

    public boolean enabled() {
        return tokenDigest != null;
    }

    /** Compares fixed-length SHA-256 digests so comparison length does not depend on token length. */
    public boolean matches(String candidate) {
        if (!enabled() || candidate == null) return false;
        return MessageDigest.isEqual(tokenDigest, digest(candidate));
    }

    private static boolean isBearerToken(String value) {
        boolean paddingStarted = false;
        boolean hasContent = false;
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            boolean allowed = character >= 'A' && character <= 'Z'
                    || character >= 'a' && character <= 'z'
                    || character >= '0' && character <= '9'
                    || "-._~+/".indexOf(character) >= 0;
            if (character == '=') {
                paddingStarted = true;
            } else if (!allowed || paddingStarted) {
                return false;
            } else {
                hasContent = true;
            }
        }
        return hasContent;
    }

    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    @Override
    public String toString() {
        return "ApiAuthenticationConfig[enabled=" + enabled() + ", token="
                + (enabled() ? "<redacted>" : "<not-configured>") + "]";
    }
}
