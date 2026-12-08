/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import com.mirth.connect.donkey.model.channel.ConnectorProperties;
import com.mirth.connect.donkey.model.channel.DestinationConnectorProperties;
import com.mirth.connect.donkey.model.channel.DestinationConnectorPropertiesInterface;
import com.mirth.connect.donkey.util.DonkeyElement;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Settings for the Pull-serve destination: which queue the message joins, and what the batch is called.
 *
 * <p>Serialised into the channel XML under this class's fully qualified name. Renaming or moving it breaks every
 * channel already using it.
 */
public class PullServeDispatcherProperties extends ConnectorProperties
        implements DestinationConnectorPropertiesInterface {

    private DestinationConnectorProperties destinationConnectorProperties;

    private String queueName;
    private String batchId;
    private String contentType;
    private String charset;

    public PullServeDispatcherProperties() {
        // Queue settings available, response validation off (the answer is a short JSON receipt).
        destinationConnectorProperties = new DestinationConnectorProperties(false);

        queueName = "";
        batchId = "${linkTrakIdempotencyKey}";
        contentType = "application/xml";
        charset = "UTF-8";
    }

    public PullServeDispatcherProperties(PullServeDispatcherProperties other) {
        super(other);
        destinationConnectorProperties = new DestinationConnectorProperties(other.getDestinationConnectorProperties());
        queueName = other.queueName;
        batchId = other.batchId;
        contentType = other.contentType;
        charset = other.charset;
    }

    @Override
    public String getProtocol() {
        return "PULLSERVE";
    }

    /** Must match the name in destination.xml exactly. */
    @Override
    public String getName() {
        return "Pull-serve";
    }

    @Override
    public String toFormattedString() {
        return "QUEUE: " + queueName + "\nBATCH ID: " + batchId + "\nCONTENT TYPE: " + contentType;
    }

    @Override
    public DestinationConnectorProperties getDestinationConnectorProperties() {
        return destinationConnectorProperties;
    }

    /** The answer is a receipt this connector writes itself: there is nothing to validate. */
    @Override
    public boolean canValidateResponse() {
        return false;
    }

    @Override
    public ConnectorProperties clone() {
        return new PullServeDispatcherProperties(this);
    }

    /** The named queue; the Pull-serve Listener route that serves it uses the same name. A template is allowed. */
    public String getQueueName() { return queueName; }
    public void setQueueName(String queueName) { this.queueName = queueName; }
    /** The batch id; a template. Blank or unresolved gives an id that is stable for the message. */
    public String getBatchId() { return batchId; }
    public void setBatchId(String batchId) { this.batchId = batchId; }
    /** Served with the batch. */
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    public String getCharset() { return charset; }
    public void setCharset(String charset) { this.charset = charset; }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof PullServeDispatcherProperties)) {
            return false;
        }
        PullServeDispatcherProperties o = (PullServeDispatcherProperties) obj;
        return Objects.equals(queueName, o.queueName) && Objects.equals(batchId, o.batchId)
                && Objects.equals(contentType, o.contentType) && Objects.equals(charset, o.charset)
                && Objects.equals(destinationConnectorProperties, o.destinationConnectorProperties);
    }

    @Override
    public int hashCode() {
        return Objects.hash(queueName, batchId, contentType);
    }

    @Override
    public void migrate3_0_1(DonkeyElement element) {
    }

    @Override
    public void migrate3_0_2(DonkeyElement element) {
    }

    /** Usage statistics: the shape of the configuration only, never a queue name. */
    @Override
    public Map<String, Object> getPurgedProperties() {
        Map<String, Object> purged = new LinkedHashMap<String, Object>();
        purged.put("contentType", contentType);
        purged.put("destinationConnectorProperties", destinationConnectorProperties == null ? null
                : destinationConnectorProperties.getPurgedProperties());
        return purged;
    }
}
