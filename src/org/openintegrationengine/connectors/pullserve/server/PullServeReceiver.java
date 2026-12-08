/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import com.mirth.connect.donkey.model.event.ConnectionStatusEventType;
import com.mirth.connect.donkey.model.event.ErrorEventType;
import com.mirth.connect.donkey.model.message.RawMessage;
import com.mirth.connect.donkey.server.ConnectorTaskException;
import com.mirth.connect.donkey.server.channel.DispatchResult;
import com.mirth.connect.donkey.server.channel.SourceConnector;
import com.mirth.connect.donkey.server.event.ConnectionStatusEvent;
import com.mirth.connect.donkey.server.event.ErrorEvent;
import com.mirth.connect.server.controllers.ControllerFactory;
import com.mirth.connect.server.controllers.EventController;
import com.mirth.connect.server.util.TemplateValueReplacer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.openintegrationengine.connectors.pullserve.AckMode;
import org.openintegrationengine.connectors.pullserve.Batch;
import org.openintegrationengine.connectors.pullserve.BatchLedger;
import org.openintegrationengine.connectors.pullserve.BatchState;
import org.openintegrationengine.connectors.pullserve.CallbackAuth;
import org.openintegrationengine.connectors.pullserve.LedgerException;
import org.openintegrationengine.connectors.pullserve.ListenerAuth;
import org.openintegrationengine.connectors.pullserve.PullServeProtocol;
import org.openintegrationengine.connectors.pullserve.PullServeReceiverProperties;
import org.openintegrationengine.connectors.pullserve.Route;
import org.openintegrationengine.connectors.pullserve.ServeEngine;
import org.openintegrationengine.connectors.pullserve.ServeResult;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The Pull-serve Listener: serves the batches the Pull-serve destination queued.
 *
 * <p>{@code GET {path}} is the next batch, {@code GET {path}/{id}} replays an earlier one, and
 * {@code POST {path}/{id}/ack} confirms one. Every state change is a compare-and-set in the shared ledger, and
 * the confirmation to link-trak is a leased, retried callback, so it is sent once whichever node served the batch.
 */
public class PullServeReceiver extends SourceConnector {

    private static final String CONNECTOR_TYPE = "Pull-serve Listener";
    private static final long DAY_MILLIS = 86_400_000L;
    private static final int SWEEP_SECONDS = 15;
    private static final int PURGE_EVERY_SWEEPS = 240;

    private final Logger logger = LogManager.getLogger(getClass());
    private final TemplateValueReplacer replacer = new TemplateValueReplacer();
    private final EventController eventController = ControllerFactory.getFactory().createEventController();
    private final AtomicBoolean draining = new AtomicBoolean();

    private Server server;
    private ScheduledExecutorService sweeper;
    private volatile ServeEngine engine;
    private volatile BatchLedger ledger;
    private volatile CallbackClient callback;
    private int sweeps;

    /* Resolved once at deploy. */
    private String host;
    private int port;
    private int timeout;
    private Charset charset;
    private List<Route> routes;
    private List<String> queues;
    private ListenerAuth auth;
    private String apiKey;
    private String basicUser;
    private String basicPassword;
    private AckMode ackMode;
    private long redeliverAfterMillis;
    private long retentionMillis;
    private String defaultContentType;
    private int emptyStatus;
    private String emptyBody;
    private boolean recordCalls;
    private PullServeReceiverProperties resolved;

    @Override
    public PullServeReceiverProperties getConnectorProperties() {
        return (PullServeReceiverProperties) super.getConnectorProperties();
    }

    @Override
    public void onDeploy() throws ConnectorTaskException {
        PullServeReceiverProperties props = getConnectorProperties();
        String channelName = getChannel() == null ? getChannelId() : getChannel().getName();

        host = resolve(props.getListenerConnectorProperties().getHost(), channelName);
        port = parseInt(resolve(props.getListenerConnectorProperties().getPort(), channelName), -1);
        if (port <= 0 || port > 65535) {
            throw new ConnectorTaskException("Invalid listener port: " + props.getListenerConnectorProperties().getPort());
        }
        timeout = parseInt(resolve(props.getTimeout(), channelName), 30000);
        try {
            charset = Charset.forName(resolve(props.getCharset(), channelName).trim());
        } catch (RuntimeException e) {
            charset = StandardCharsets.UTF_8;
        }
        try {
            routes = PullServeProtocol.parseRoutes(resolve(props.getRoutes(), channelName));
        } catch (IllegalArgumentException e) {
            throw new ConnectorTaskException(CONNECTOR_TYPE + ": " + e.getMessage());
        }
        if (routes.isEmpty()) {
            throw new ConnectorTaskException(CONNECTOR_TYPE + ": no routes are configured");
        }
        queues = new ArrayList<String>(new LinkedHashSet<String>(routes.stream().map(Route::getQueue).toList()));
        auth = props.getAuthType() == null ? ListenerAuth.NONE : props.getAuthType();
        apiKey = resolve(props.getApiKey(), channelName);
        basicUser = resolve(props.getBasicUsername(), channelName);
        basicPassword = resolve(props.getBasicPassword(), channelName);
        ackMode = props.getAckMode() == null ? AckMode.EXPLICIT : props.getAckMode();
        redeliverAfterMillis = parseLong(resolve(props.getRedeliverAfterMinutes(), channelName), 60L) * 60_000L;
        retentionMillis = Math.max(1L, parseLong(resolve(props.getRetentionDays(), channelName), 30L)) * DAY_MILLIS;
        defaultContentType = resolve(props.getContentType(), channelName);
        emptyStatus = parseInt(resolve(props.getEmptyStatus(), channelName), 204);
        emptyBody = resolve(props.getEmptyBody(), channelName);
        recordCalls = props.isRecordCalls();

        resolved = props;
        if (auth == ListenerAuth.NONE) {
            logger.warn("Pull-serve Listener on channel {} serves queued batches to unauthenticated callers", getChannelId());
        }
        eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(), getSourceName(),
                ConnectionStatusEventType.IDLE));
    }

    @Override
    public void onUndeploy() throws ConnectorTaskException {
    }

    @Override
    public void onStart() throws ConnectorTaskException {
        ledger = LedgerProvider.get();
        try {
            ((JdbcBatchLedger) ledger).ensureSchema();
        } catch (LedgerException e) {
            throw new ConnectorTaskException("Pull-serve Listener could not prepare its ledger: " + e.getMessage(), e);
        }
        engine = new ServeEngine(ledger, ackMode, redeliverAfterMillis);
        callback = buildCallback();

        sweeper = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "pullserve-sweeper-" + getChannelId());
            thread.setDaemon(true);
            return thread;
        });
        sweeper.scheduleWithFixedDelay(this::sweep, 5, SWEEP_SECONDS, TimeUnit.SECONDS);

        QueuedThreadPool threadPool = new QueuedThreadPool(50, 2);
        threadPool.setName("pullserve-listener-" + getChannelId());
        server = new Server(threadPool);
        ServerConnector connector = new ServerConnector(server);
        connector.setHost(host == null || host.trim().isEmpty() ? null : host.trim());
        connector.setPort(port);
        if (timeout > 0) {
            connector.setIdleTimeout(timeout);
        }
        server.addConnector(connector);
        server.setHandler(new Handler());
        try {
            server.start();
        } catch (Exception e) {
            server = null;
            stopSweeper();
            throw new ConnectorTaskException("Failed to start Pull-serve Listener on " + host + ":" + port, e);
        }
        eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(), getSourceName(),
                ConnectionStatusEventType.IDLE));
    }

    private CallbackClient buildCallback() throws ConnectorTaskException {
        boolean wanted = routes.stream().anyMatch(Route::hasCallback);
        if (!wanted) {
            return null;
        }
        String channelName = getChannel() == null ? getChannelId() : getChannel().getName();
        PullServeReceiverProperties p = resolved;
        CallbackAuth callbackAuth = p.getCallbackAuthType() == null ? CallbackAuth.NONE : p.getCallbackAuthType();
        try {
            return new CallbackClient(resolve(p.getCallbackServerUrl(), channelName), callbackAuth,
                    resolve(p.getCallbackApiKey(), channelName), resolve(p.getCallbackHmacSecret(), channelName),
                    resolve(p.getCallbackBearerToken(), channelName), resolve(p.getCallbackKeyStorePath(), channelName),
                    resolve(p.getCallbackKeyStorePassword(), channelName), p.getCallbackKeyStoreType(),
                    parseInt(resolve(p.getCallbackTimeout(), channelName), 30000));
        } catch (IOException e) {
            throw new ConnectorTaskException(CONNECTOR_TYPE + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void onStop() throws ConnectorTaskException {
        stopSweeper();
        stopServer();
    }

    @Override
    public void onHalt() throws ConnectorTaskException {
        stopSweeper();
        stopServer();
    }

    private void stopSweeper() {
        if (sweeper != null) {
            sweeper.shutdownNow();
            sweeper = null;
        }
    }

    private void stopServer() throws ConnectorTaskException {
        if (server == null) {
            return;
        }
        try {
            server.stop();
        } catch (Exception e) {
            throw new ConnectorTaskException("Failed to stop Pull-serve Listener on " + host + ":" + port, e);
        } finally {
            server = null;
            eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(), getSourceName(),
                    ConnectionStatusEventType.DISCONNECTED));
        }
    }

    /** Nothing to answer on recovery: the audit message has no caller waiting. */
    @Override
    public void handleRecoveredResponse(DispatchResult dispatchResult) {
        finishDispatch(dispatchResult);
    }

    private class Handler extends AbstractHandler {

        @Override
        public void handle(String target, Request baseRequest, HttpServletRequest request,
                HttpServletResponse response) throws IOException {
            baseRequest.setHandled(true);
            eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(), getSourceName(),
                    ConnectionStatusEventType.RECEIVING));
            try {
                service(request, response);
            } catch (LedgerException e) {
                logger.warn("Pull-serve Listener on channel {} could not use the ledger", getChannelId(), e);
                response.setHeader("Retry-After", "5");
                writeText(response, 503, "The ledger is unavailable; try again shortly");
            } catch (Throwable t) {
                logger.error("Pull-serve Listener on channel {} failed to handle a request", getChannelId(), t);
                eventController.dispatchEvent(new ErrorEvent(getChannelId(), getMetaDataId(), null,
                        ErrorEventType.SOURCE_CONNECTOR, getSourceName(), CONNECTOR_TYPE, t.getMessage(), t));
                if (!response.isCommitted()) {
                    writeText(response, 500, "Unhandled error processing the request");
                }
            } finally {
                eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(),
                        getSourceName(), ConnectionStatusEventType.IDLE));
            }
        }
    }

    private void service(HttpServletRequest request, HttpServletResponse response) throws IOException, LedgerException {
        String method = request.getMethod();
        // OPTIONS is a reachability check; answer it without credentials or a body.
        if ("OPTIONS".equalsIgnoreCase(method)) {
            response.setHeader("Allow", "GET, POST, OPTIONS");
            response.setStatus(204);
            return;
        }
        String uri = request.getRequestURI();
        Route route = PullServeProtocol.matchRoute(routes, uri);
        if (route == null) {
            writeText(response, 404, "No Pull-serve route at " + uri);
            return;
        }
        if (!authenticated(request)) {
            if (auth == ListenerAuth.BASIC) {
                response.setHeader("WWW-Authenticate", "Basic realm=\"pull-serve\"");
            }
            writeText(response, 401, "Unauthenticated");
            return;
        }
        String rest = PullServeProtocol.remainder(route, uri);
        long now = System.currentTimeMillis();
        if ("GET".equalsIgnoreCase(method)) {
            if (rest.isEmpty()) {
                collect(request, response, route, now);
                return;
            }
            String id = PullServeProtocol.batchIdOf(rest, false);
            if (id != null) {
                replay(response, route, id);
                return;
            }
            writeText(response, 404, "No Pull-serve route at " + uri);
            return;
        }
        if ("POST".equalsIgnoreCase(method)) {
            String id = PullServeProtocol.batchIdOf(rest, true);
            if (id != null) {
                acknowledge(response, route, id, now);
                return;
            }
            writeText(response, 404, "POST is for {path}/{batchId}/ack");
            return;
        }
        response.setHeader("Allow", "GET, POST, OPTIONS");
        writeText(response, 405, "Only GET and POST are accepted");
    }

    private void collect(HttpServletRequest request, HttpServletResponse response, Route route, long now)
            throws IOException, LedgerException {
        String clientTx = PullServeProtocol.cleanTransactionId(request.getHeader(PullServeProtocol.TRANSACTION_HEADER));
        ServeResult result = engine.serve(route, clientTx, now);
        if (result.getAcknowledgedPrevious() > 0) {
            triggerCallbacks();
        }
        if (result.getKind() == ServeResult.Kind.EMPTY) {
            if (emptyStatus == 204) {
                response.setStatus(204);
            } else {
                write(response, emptyStatus, PullServeProtocol.withCharset(defaultContentType, charset.name()), emptyBody);
            }
            return;
        }
        Batch batch = result.getBatch();
        sendBatch(response, batch);
        record("served", batch);
        if (ackMode == AckMode.ON_READ && route.hasCallback()) {
            triggerCallbacks();
        }
    }

    private void replay(HttpServletResponse response, Route route, String id) throws IOException, LedgerException {
        ServeResult result = engine.replay(route, id);
        if (result.getKind() != ServeResult.Kind.BATCH) {
            writeText(response, 404, "No earlier batch " + id + " on this route");
            return;
        }
        sendBatch(response, result.getBatch());
        record("replayed", result.getBatch());
    }

    private void acknowledge(HttpServletResponse response, Route route, String id, long now) throws IOException, LedgerException {
        ServeResult result = engine.acknowledge(route, id, now);
        switch (result.getKind()) {
            case ACKNOWLEDGED:
                record("acknowledged", result.getBatch());
                if (route.hasCallback() && ackMode != AckMode.ON_READ) {
                    triggerCallbacks();
                }
                write(response, 200, "application/json", PullServeProtocol.auditBody("acknowledged", route.getQueue(), id,
                        BatchState.ACKNOWLEDGED.wire(), result.getBatch().getServeCount()));
                break;
            case ALREADY_ACKNOWLEDGED:
                write(response, 200, "application/json", PullServeProtocol.auditBody("already-acknowledged", route.getQueue(), id,
                        BatchState.ACKNOWLEDGED.wire(), result.getBatch().getServeCount()));
                break;
            case NOT_SERVED:
                writeText(response, 409, "Batch " + id + " has not been served, so it cannot be acknowledged");
                break;
            case NOT_FOUND:
            default:
                writeText(response, 404, "No batch " + id + " on this route");
                break;
        }
    }

    private void sendBatch(HttpServletResponse response, Batch batch) throws IOException {
        String contentType = batch.getContentType() == null || batch.getContentType().trim().isEmpty()
                ? defaultContentType : batch.getContentType();
        response.setHeader(PullServeProtocol.TRANSACTION_HEADER, batch.getBatchId());
        response.setHeader(PullServeProtocol.STATE_HEADER, batch.getState().wire());
        response.setHeader(PullServeProtocol.SERVE_COUNT_HEADER, Integer.toString(batch.getServeCount()));
        write(response, 200, PullServeProtocol.withCharset(contentType, charset.name()),
                batch.getPayload() == null ? "" : batch.getPayload());
    }

    /** Puts each call in the channel's message log, when asked to. A failure here never fails the call. */
    private void record(String event, Batch batch) {
        if (!recordCalls) {
            return;
        }
        DispatchResult dispatchResult = null;
        try {
            Map<String, Object> sourceMap = new LinkedHashMap<String, Object>();
            sourceMap.put("pullServeQueue", batch.getQueue());
            sourceMap.put("pullServeBatchId", batch.getBatchId());
            sourceMap.put("pullServeEvent", event);
            dispatchResult = dispatchRawMessage(new RawMessage(PullServeProtocol.auditBody(event, batch.getQueue(),
                    batch.getBatchId(), batch.getState().wire(), batch.getServeCount()), null, sourceMap));
        } catch (Exception e) {
            logger.debug("Pull-serve Listener could not record a call on channel {}", getChannelId(), e);
        } finally {
            if (dispatchResult != null) {
                finishDispatch(dispatchResult);
            }
        }
    }

    private boolean authenticated(HttpServletRequest request) {
        switch (auth) {
            case API_KEY:
                return PullServeProtocol.apiKeyMatches(request.getHeader(PullServeProtocol.API_KEY_HEADER), apiKey);
            case BASIC:
                return PullServeProtocol.basicMatches(request.getHeader("Authorization"), basicUser, basicPassword);
            case NONE:
            default:
                return true;
        }
    }

    /** Runs in the background now rather than waiting for the next sweep. */
    private void triggerCallbacks() {
        ScheduledExecutorService executor = sweeper;
        if (executor != null && !executor.isShutdown()) {
            executor.execute(this::drainCallbacks);
        }
    }

    private void sweep() {
        try {
            drainCallbacks();
            if (++sweeps % PURGE_EVERY_SWEEPS == 0) {
                int purged = engine.purge(queues, System.currentTimeMillis() - retentionMillis);
                if (purged > 0) {
                    logger.info("Pull-serve Listener on channel {} removed {} batches past retention", getChannelId(), purged);
                }
            }
        } catch (Throwable t) {
            logger.warn("Pull-serve Listener sweep failed on channel {}", getChannelId(), t);
        }
    }

    /**
     * Sends every due callback. The lease makes it safe on several nodes: a node that does not win the lease
     * skips the batch, and a batch whose node died is picked up again when its lease lapses.
     */
    void drainCallbacks() {
        CallbackClient client = callback;
        BatchLedger current = ledger;
        if (client == null || current == null || !draining.compareAndSet(false, true)) {
            return;
        }
        try {
            long now = System.currentTimeMillis();
            for (Batch due : current.pendingCallbacks(queues, now, 25)) {
                String identifier = PullServeProtocol.callbackIdentifierOf(routes, due.getQueue());
                if (identifier.isEmpty()
                        || !current.leaseCallback(due.getQueue(), due.getBatchId(), now, now + 2L * timeoutOf() + 5000L)) {
                    continue;
                }
                sendCallback(client, current, due, identifier);
            }
        } catch (Throwable t) {
            logger.warn("Pull-serve Listener could not send callbacks on channel {}", getChannelId(), t);
        } finally {
            draining.set(false);
        }
    }

    private void sendCallback(CallbackClient client, BatchLedger current, Batch due, String identifier) throws LedgerException {
        BatchState state = PullServeProtocol.confirmingState(ackMode);
        String error = null;
        try {
            int status = client.post(identifier, PullServeProtocol.callbackBody(due, state), PullServeProtocol.callbackKey(due, state));
            if (PullServeProtocol.callbackSucceeded(status)) {
                current.callbackDone(due.getQueue(), due.getBatchId());
                return;
            }
            error = "link-trak answered " + status;
        } catch (IOException e) {
            error = "could not reach link-trak: " + e.getMessage();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            error = "interrupted";
        }
        int attempts = due.getCallbackAttempts() + 1;
        logger.warn("Pull-serve callback for batch {} on {} failed (attempt {}): {}", due.getBatchId(), due.getQueue(), attempts, error);
        if (attempts == 1 || attempts % 10 == 0) {
            eventController.dispatchEvent(new ErrorEvent(getChannelId(), getMetaDataId(), null, ErrorEventType.SOURCE_CONNECTOR,
                    getSourceName(), CONNECTOR_TYPE, "Callback to link-trak failed for batch " + due.getBatchId() + ": " + error, null));
        }
        current.callbackFailed(due.getQueue(), due.getBatchId(), error,
                System.currentTimeMillis() + PullServeProtocol.callbackBackoffMillis(attempts));
    }

    private long timeoutOf() {
        return parseInt(resolve(resolved.getCallbackTimeout(), getChannelId()), 30000);
    }

    private void writeText(HttpServletResponse response, int status, String text) throws IOException {
        write(response, status, "text/plain", text);
    }

    private void write(HttpServletResponse response, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(charset);
        response.setStatus(status);
        response.setContentType(contentType.toLowerCase(java.util.Locale.ROOT).contains("charset=") ? contentType
                : contentType + "; charset=" + charset.name());
        response.setContentLength(bytes.length);
        response.getOutputStream().write(bytes);
    }

    private String resolve(String value, String channelName) {
        String resolvedValue = replacer.replaceValues(value, getChannelId(), channelName);
        return resolvedValue == null ? "" : resolvedValue;
    }

    private static int parseInt(String value, int fallback) {
        try {
            return Integer.parseInt(value.trim());
        } catch (RuntimeException e) {
            return fallback;
        }
    }

    private static long parseLong(String value, long fallback) {
        try {
            return Long.parseLong(value.trim());
        } catch (RuntimeException e) {
            return fallback;
        }
    }
}
