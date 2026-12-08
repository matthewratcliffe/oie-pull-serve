/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import org.openintegrationengine.connectors.pullserve.CallbackAuth;
import org.openintegrationengine.connectors.pullserve.PullServeProtocol;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.Duration;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * Posts the delivery confirmation to link-trak ({@code POST {server}/api/oie/callback/{identifier}}), authenticated
 * like the Link-trak Sender: API key, HMAC signature, mTLS client certificate or OAuth2 bearer token.
 */
final class CallbackClient {

    private final HttpClient http;
    private final String serverUrl;
    private final CallbackAuth auth;
    private final String apiKey;
    private final String hmacSecret;
    private final String bearerToken;
    private final int timeoutMillis;

    CallbackClient(String serverUrl, CallbackAuth auth, String apiKey, String hmacSecret, String bearerToken,
            String keyStorePath, String keyStorePassword, String keyStoreType, int timeoutMillis) throws IOException {
        this.serverUrl = serverUrl;
        this.auth = auth == null ? CallbackAuth.NONE : auth;
        this.apiKey = apiKey;
        this.hmacSecret = hmacSecret;
        this.bearerToken = bearerToken;
        this.timeoutMillis = timeoutMillis > 0 ? timeoutMillis : 30000;
        HttpClient.Builder builder = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(15));
        if (this.auth == CallbackAuth.MTLS) {
            builder.sslContext(clientCertificateContext(keyStorePath, keyStorePassword, keyStoreType));
        }
        http = builder.build();
    }

    /** The HTTP status link-trak answered. A connection failure is an IOException. */
    int post(String identifier, String body, String idempotencyKey) throws IOException, InterruptedException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(PullServeProtocol.callbackUrl(serverUrl, identifier)))
                .timeout(Duration.ofMillis(timeoutMillis))
                .header("Content-Type", "application/json; charset=utf-8")
                .header(PullServeProtocol.IDEMPOTENCY_HEADER, idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofByteArray(bytes));
        switch (auth) {
            case API_KEY:
                request.header(PullServeProtocol.API_KEY_HEADER, apiKey);
                break;
            case HMAC:
                request.header(PullServeProtocol.SIGNATURE_HEADER, PullServeProtocol.sign(bytes, hmacSecret));
                break;
            case OAUTH2_BEARER:
                request.header("Authorization", "Bearer " + bearerToken.trim());
                break;
            case MTLS:
            case NONE:
            default:
                break;
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private static SSLContext clientCertificateContext(String path, String password, String type) throws IOException {
        char[] secret = password == null ? new char[0] : password.toCharArray();
        try (InputStream in = Files.newInputStream(Paths.get(path))) {
            KeyStore store = KeyStore.getInstance(type == null || type.trim().isEmpty() ? "PKCS12" : type.trim());
            store.load(in, secret);
            KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keys.init(store, secret);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keys.getKeyManagers(), null, null);
            return context;
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("could not load the client certificate key store " + path + ": " + e.getMessage(), e);
        }
    }
}
