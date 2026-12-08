/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import com.mirth.connect.donkey.model.channel.ConnectorProperties;
import com.mirth.connect.donkey.model.event.ConnectionStatusEventType;
import com.mirth.connect.donkey.model.message.ConnectorMessage;
import com.mirth.connect.donkey.model.message.Response;
import com.mirth.connect.donkey.model.message.Status;
import com.mirth.connect.donkey.server.ConnectorTaskException;
import com.mirth.connect.donkey.server.channel.DestinationConnector;
import com.mirth.connect.donkey.server.event.ConnectionStatusEvent;
import com.mirth.connect.server.controllers.ControllerFactory;
import com.mirth.connect.server.controllers.EventController;
import com.mirth.connect.server.util.TemplateValueReplacer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.openintegrationengine.connectors.pullserve.Batch;
import org.openintegrationengine.connectors.pullserve.BatchLedger;
import org.openintegrationengine.connectors.pullserve.LedgerException;
import org.openintegrationengine.connectors.pullserve.PullServeDispatcherProperties;
import org.openintegrationengine.connectors.pullserve.PullServeProtocol;

/**
 * The Pull-serve destination: files the message in the ledger as a named batch, to be served to whoever pulls it.
 * Queueing is idempotent on (queue, batch id), so a retried message never makes a second batch.
 */
public class PullServeDispatcher extends DestinationConnector {

    /** Names are used in URLs and JSON without escaping, so they are kept plain. */
    private static final java.util.regex.Pattern SAFE = java.util.regex.Pattern.compile("[A-Za-z0-9._:-]{1,100}");

    private final Logger logger = LogManager.getLogger(getClass());
    private final EventController eventController = ControllerFactory.getFactory().createEventController();
    private final TemplateValueReplacer replacer = new TemplateValueReplacer();

    @Override
    public void onDeploy() throws ConnectorTaskException {
        eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(),
                getDestinationName(), ConnectionStatusEventType.IDLE));
    }

    @Override
    public void onUndeploy() throws ConnectorTaskException {
    }

    @Override
    public void onStart() throws ConnectorTaskException {
    }

    @Override
    public void onStop() throws ConnectorTaskException {
    }

    @Override
    public void onHalt() throws ConnectorTaskException {
    }

    /** Deliberately empty, as in the Link-trak Sender: templates are resolved in {@link #send} into locals. */
    @Override
    public void replaceConnectorProperties(ConnectorProperties connectorProperties, ConnectorMessage message) {
    }

    @Override
    public Response send(ConnectorProperties connectorProperties, ConnectorMessage message) throws InterruptedException {
        PullServeDispatcherProperties props = (PullServeDispatcherProperties) connectorProperties;
        String queue = resolve(props.getQueueName(), message).trim();
        if (!SAFE.matcher(queue).matches()) {
            return new Response(Status.ERROR, null, "Pull-serve: the queue name must be 1 to 100 letters, digits, dots, colons, underscores or hyphens: " + queue);
        }
        String batchId = resolve(props.getBatchId(), message).trim();
        if (PullServeProtocol.unresolved(batchId)) {
            batchId = PullServeProtocol.fallbackBatchId(getChannelId(), message.getMessageId(), message.getMetaDataId());
        }
        if (!SAFE.matcher(batchId).matches()) {
            return new Response(Status.ERROR, null, "Pull-serve: the batch id must be 1 to 100 letters, digits, dots, colons, underscores or hyphens: " + batchId);
        }

        Batch batch = new Batch();
        batch.setQueue(queue);
        batch.setBatchId(batchId);
        batch.setContentType(blankTo(resolve(props.getContentType(), message), "application/xml"));
        batch.setPayload(message.getEncoded() == null || message.getEncoded().getContent() == null
                ? "" : message.getEncoded().getContent());
        batch.setChannelId(getChannelId());
        batch.setMessageId(message.getMessageId());
        batch.setQueuedAt(System.currentTimeMillis());

        eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(),
                getDestinationName(), ConnectionStatusEventType.SENDING));
        try {
            BatchLedger ledger = LedgerProvider.get();
            boolean added = ledger.enqueue(batch);
            message.getConnectorMap().put("pullServeQueue", queue);
            message.getConnectorMap().put("pullServeBatchId", batchId);
            String body = "{\"queue\":\"" + queue + "\",\"batchId\":\"" + batchId
                    + "\",\"state\":\"queued\",\"duplicate\":" + !added + "}";
            String status = added ? "Queued batch " + batchId + " on " + queue
                    : "Batch " + batchId + " was already queued on " + queue + "; nothing added";
            return new Response(Status.SENT, body, status);
        } catch (LedgerException e) {
            // The database is unavailable: retry from the destination queue, when it is on.
            logger.warn("Pull-serve could not queue batch {} on {}", batchId, queue, e);
            return new Response(Status.QUEUED, null, "Could not reach the ledger: " + e.getMessage(), e.toString());
        } finally {
            eventController.dispatchEvent(new ConnectionStatusEvent(getChannelId(), getMetaDataId(),
                    getDestinationName(), ConnectionStatusEventType.IDLE));
        }
    }

    private String resolve(String value, ConnectorMessage message) {
        String resolved = replacer.replaceValues(value, message);
        return resolved == null ? "" : resolved;
    }

    private static String blankTo(String value, String fallback) {
        return value == null || value.trim().isEmpty() ? fallback : value.trim();
    }
}
