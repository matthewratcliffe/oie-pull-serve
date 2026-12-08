/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The wire contract of the Pull-serve connectors in one place, with no engine dependencies: routes, request
 * paths, credentials, the callback to link-trak and the status codes that decide whether it is retried.
 */
public final class PullServeProtocol {

    /** Tags a batch: set on every answer, and read from the request when the caller supplies one. */
    public static final String TRANSACTION_HEADER = "TRANSACTION_ID";

    /** The ledger state of the batch just answered. */
    public static final String STATE_HEADER = "X-PullServe-State";

    /** How many times the batch has been served. */
    public static final String SERVE_COUNT_HEADER = "X-PullServe-Serve-Count";

    public static final String API_KEY_HEADER = "X-Api-Key";
    public static final String SIGNATURE_HEADER = "X-LinkTrak-Signature";
    public static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    /** link-trak's OIE callback route. */
    public static final String CALLBACK_ROUTE = "api/oie/callback";

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private PullServeProtocol() {
    }

    /**
     * Parses the route lines: {@code /path queue [callback-identifier]}, whitespace separated. Blank lines and
     * lines starting with {@code #} are skipped. Paths start with a slash, have none at the end, and may not repeat;
     * a queue may be served by several paths.
     *
     * @throws IllegalArgumentException naming the first bad line
     */
    public static List<Route> parseRoutes(String text) {
        List<Route> routes = new ArrayList<Route>();
        if (text == null) {
            return routes;
        }
        int number = 0;
        for (String raw : text.split("\\r?\\n")) {
            number++;
            String line = raw.trim();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] parts = line.split("\\s+");
            if (parts.length < 2 || parts.length > 3) {
                throw new IllegalArgumentException("Route line " + number + " must be: /path queue [callback-identifier]");
            }
            String path = normalisePath(parts[0]);
            if ("/".equals(path)) {
                throw new IllegalArgumentException("Route line " + number + ": the path cannot be /");
            }
            for (Route existing : routes) {
                if (existing.getPath().equals(path)) {
                    throw new IllegalArgumentException("Route line " + number + ": " + path + " is listed twice");
                }
            }
            String callback = parts.length == 3 ? parts[2] : "";
            for (Route existing : routes) {
                if (existing.getQueue().equals(parts[1]) && !existing.getCallbackIdentifier().equals(callback)) {
                    throw new IllegalArgumentException("Route line " + number + ": queue " + parts[1]
                            + " is already listed with a different callback identifier");
                }
            }
            routes.add(new Route(path, parts[1], callback));
        }
        return routes;
    }

    /** Starts with a slash, never ends with one (the root stays "/"). */
    public static String normalisePath(String path) {
        String value = path == null ? "" : path.trim();
        if (!value.startsWith("/")) {
            value = "/" + value;
        }
        while (value.length() > 1 && value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    /** The longest route the request path is at or under, or null. */
    public static Route matchRoute(List<Route> routes, String uri) {
        String value = uri == null ? "/" : uri;
        Route best = null;
        for (Route route : routes) {
            String path = route.getPath();
            if ((value.equals(path) || value.startsWith(path + "/")) && (best == null || path.length() > best.getPath().length())) {
                best = route;
            }
        }
        return best;
    }

    /** What follows the route's path: empty for the collection, otherwise starting with a slash. */
    public static String remainder(Route route, String uri) {
        String rest = uri.substring(route.getPath().length());
        while (rest.endsWith("/")) {
            rest = rest.substring(0, rest.length() - 1);
        }
        return rest;
    }

    /** The batch id of {@code /{id}} or {@code /{id}/ack}, or null when the shape is not one of those. */
    public static String batchIdOf(String remainder, boolean acknowledge) {
        if (remainder == null || !remainder.startsWith("/")) {
            return null;
        }
        String[] segments = remainder.substring(1).split("/", -1);
        if (acknowledge) {
            return segments.length == 2 && "ack".equals(segments[1]) && !segments[0].isEmpty() ? decode(segments[0]) : null;
        }
        return segments.length == 1 && !segments[0].isEmpty() ? decode(segments[0]) : null;
    }

    private static String decode(String segment) {
        try {
            return java.net.URLDecoder.decode(segment.replace("+", "%2B"), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** The link-trak callback URL: {@code {server}/api/oie/callback/{identifier}}, each segment encoded. */
    public static String callbackUrl(String serverUrl, String identifier) {
        String base = serverUrl == null ? "" : serverUrl.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        StringBuilder url = new StringBuilder(base).append('/').append(CALLBACK_ROUTE);
        for (String segment : (identifier == null ? "" : identifier.trim()).split("/")) {
            if (!segment.isEmpty()) {
                url.append('/').append(URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20"));
            }
        }
        return url.toString();
    }

    /** The JSON the callback posts. The batch id is the key link-trak's callback step correlates on. */
    public static String callbackBody(Batch batch, BatchState confirmedState) {
        StringBuilder json = new StringBuilder("{");
        field(json, "source", "pull-serve", true);
        field(json, "queue", batch.getQueue(), false);
        field(json, "batchId", batch.getBatchId(), false);
        field(json, "state", confirmedState.wire(), false);
        field(json, "queuedAt", iso(batch.getQueuedAt()), false);
        field(json, "servedAt", iso(batch.getServedAt()), false);
        field(json, "acknowledgedAt", iso(batch.getAcknowledgedAt()), false);
        json.append(",\"serveCount\":").append(batch.getServeCount());
        field(json, "clientTransactionId", batch.getClientTransactionId(), false);
        field(json, "channelId", batch.getChannelId(), false);
        json.append(",\"messageId\":").append(batch.getMessageId());
        return json.append('}').toString();
    }

    /** The state whose callback is due: served in legacy mode, otherwise acknowledged. */
    public static BatchState confirmingState(AckMode mode) {
        return mode == AckMode.ON_READ ? BatchState.SERVED : BatchState.ACKNOWLEDGED;
    }

    private static String iso(long millis) {
        return millis <= 0 ? null : Instant.ofEpochMilli(millis).toString();
    }

    private static void field(StringBuilder json, String name, String value, boolean first) {
        if (!first) {
            json.append(',');
        }
        json.append('"').append(name).append("\":");
        if (value == null) {
            json.append("null");
            return;
        }
        json.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"': json.append("\\\""); break;
                case '\\': json.append("\\\\"); break;
                case '\n': json.append("\\n"); break;
                case '\r': json.append("\\r"); break;
                case '\t': json.append("\\t"); break;
                default:
                    if (c < 0x20) {
                        json.append(String.format("\\u%04x", (int) c));
                    } else {
                        json.append(c);
                    }
            }
        }
        json.append('"');
    }

    /** The short JSON recorded in the channel for a call: what happened to which batch. */
    public static String auditBody(String event, String queue, String batchId, String state, int serveCount) {
        StringBuilder json = new StringBuilder("{");
        field(json, "event", event, true);
        field(json, "queue", queue, false);
        field(json, "batchId", batchId, false);
        field(json, "state", state, false);
        json.append(",\"serveCount\":").append(serveCount);
        return json.append('}').toString();
    }

    /** The callback identifier of a queue (its routes must agree), or blank when it has none. */
    public static String callbackIdentifierOf(List<Route> routes, String queue) {
        for (Route route : routes) {
            if (route.getQueue().equals(queue) && route.hasCallback()) {
                return route.getCallbackIdentifier();
            }
        }
        return "";
    }

    /** Idempotency key of one callback, so link-trak can recognise a retry. */
    public static String callbackKey(Batch batch, BatchState state) {
        return batch.getQueue() + ":" + batch.getBatchId() + ":" + state.wire();
    }

    /**
     * Whether a status from link-trak settles the callback. 2xx does. Everything else is tried again with a
     * growing delay: a wrong credential or path is fixed by an operator, after which the callback must still go.
     */
    public static boolean callbackSucceeded(int status) {
        return status >= 200 && status < 300;
    }

    /** Delay before callback attempt number {@code attempts + 1}: 5 s doubling to 15 minutes. */
    public static long callbackBackoffMillis(int attempts) {
        long seconds = 5L << Math.min(Math.max(attempts, 0), 8);
        return Math.min(seconds, 900L) * 1000L;
    }

    /** A batch id that is the same every time for the same message, so an engine retry does not queue it twice. */
    public static String fallbackBatchId(String channelId, long messageId, int metaDataId) {
        return UUID.nameUUIDFromBytes((channelId + ":" + messageId + ":" + metaDataId).getBytes(StandardCharsets.UTF_8)).toString();
    }

    /** True while a template still holds an unresolved placeholder. */
    public static boolean unresolved(String value) {
        return value == null || value.trim().isEmpty() || value.contains("${");
    }

    /** {@code "sha256=" + lowercase hex HMAC-SHA256(body)}, the signature link-trak verifies. */
    public static String sign(byte[] body, String secret) {
        if (secret == null || secret.isEmpty()) {
            throw new IllegalArgumentException("The HMAC secret is blank");
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] digest = mac.doFinal(body == null ? new byte[0] : body);
            char[] hex = new char[digest.length * 2];
            for (int i = 0; i < digest.length; i++) {
                hex[i * 2] = HEX[(digest[i] >> 4) & 0xF];
                hex[i * 2 + 1] = HEX[digest[i] & 0xF];
            }
            return "sha256=" + new String(hex);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HMAC-SHA256 is not available", e);
        }
    }

    /** Constant-time API key check. A blank expected key never matches. */
    public static boolean apiKeyMatches(String presented, String expected) {
        return expected != null && !expected.isEmpty() && fixedTimeEquals(presented, expected);
    }

    /** Whether an {@code Authorization} header carries exactly these Basic credentials. */
    public static boolean basicMatches(String authorization, String user, String password) {
        if (authorization == null || user == null || user.isEmpty()) {
            return false;
        }
        String value = authorization.trim();
        if (value.length() < 6 || !value.regionMatches(true, 0, "Basic ", 0, 6)) {
            return false;
        }
        String decoded;
        try {
            decoded = new String(Base64.getDecoder().decode(value.substring(6).trim()), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return false;
        }
        return fixedTimeEquals(decoded, user + ":" + (password == null ? "" : password));
    }

    /** A transaction id from a request header, or null when absent or implausible. */
    public static String cleanTransactionId(String header) {
        if (header == null) {
            return null;
        }
        String value = header.trim();
        return value.isEmpty() || value.length() > 100 ? null : value;
    }

    /** The content type with a charset appended when it names none. */
    public static String withCharset(String contentType, String charset) {
        String type = contentType == null || contentType.trim().isEmpty() ? "application/xml" : contentType.trim();
        return type.toLowerCase(Locale.ROOT).contains("charset=") ? type : type + "; charset=" + charset;
    }

    private static boolean fixedTimeEquals(String presented, String expected) {
        if (presented == null || expected == null) {
            return false;
        }
        return MessageDigest.isEqual(presented.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
    }
}
