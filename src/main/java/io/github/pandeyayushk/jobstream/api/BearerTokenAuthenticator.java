package io.github.pandeyayushk.jobstream.api;

import com.sun.net.httpserver.HttpExchange;
import io.github.pandeyayushk.jobstream.config.ApiAuthenticationConfig;

import java.util.List;
import java.util.Objects;

/** Central HTTP bearer-token gate for protected API routes. */
final class BearerTokenAuthenticator {
    private final ApiAuthenticationConfig config;

    BearerTokenAuthenticator(ApiAuthenticationConfig config) {
        this.config = Objects.requireNonNull(config, "API authentication config cannot be null");
    }

    void authorize(HttpExchange exchange) {
        if (!config.enabled()) return;
        List<String> values = exchange.getRequestHeaders().get("Authorization");
        if (values == null || values.size() != 1) reject(exchange);
        String header = values.getFirst();
        if (header == null) reject(exchange);
        int separator = header.indexOf(' ');
        if (separator != 6 || !header.regionMatches(true, 0, "Bearer", 0, 6)) reject(exchange);
        String token = header.substring(separator + 1);
        if (!validTokenSyntax(token) || !config.matches(token)) reject(exchange);
    }

    private static boolean validTokenSyntax(String token) {
        if (token.isEmpty()) return false;
        boolean paddingStarted = false;
        boolean hasContent = false;
        for (int index = 0; index < token.length(); index++) {
            char character = token.charAt(index);
            boolean allowed = character >= 'A' && character <= 'Z'
                    || character >= 'a' && character <= 'z'
                    || character >= '0' && character <= '9'
                    || "-._~+/".indexOf(character) >= 0;
            if (character == '=') paddingStarted = true;
            else if (!allowed || paddingStarted) return false;
            else hasContent = true;
        }
        return hasContent;
    }

    private static void reject(HttpExchange exchange) {
        exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
        throw ApiException.unauthorized();
    }
}
