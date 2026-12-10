package io.notifykit.client;

/**
 * Returns a bearer token. Called before every request and every stream connection, so return a
 * cached token while it is valid. {@code forceRefresh} is set after the server rejected or
 * expired the previous one.
 */
@FunctionalInterface
public interface TokenProvider {
    String token(boolean forceRefresh);
}
