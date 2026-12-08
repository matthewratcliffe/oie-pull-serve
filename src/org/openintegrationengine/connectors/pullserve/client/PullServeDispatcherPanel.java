/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.client;

import com.mirth.connect.client.ui.panels.connectors.ConnectorSettingsPanel;
import com.mirth.connect.donkey.model.channel.ConnectorProperties;

import org.openintegrationengine.connectors.pullserve.PullServeDispatcherProperties;

import javax.swing.JTextField;

/** The desktop Administrator's settings panel for the Pull-serve destination. */
public class PullServeDispatcherPanel extends ConnectorSettingsPanel {

    private static final long serialVersionUID = 1L;

    private final JTextField queueName = FormBuilder.text(30);
    private final JTextField batchId = FormBuilder.text(30);
    private final JTextField contentType = FormBuilder.text(25);
    private final JTextField charset = FormBuilder.text(12);

    public PullServeDispatcherPanel() {
        FormBuilder form = new FormBuilder(this);

        form.section("Queue");
        form.field("Queue Name", queueName, "The Pull-serve Listener route that serves this queue uses the same name."
                + " Letters, digits, dots, colons, underscores and hyphens.");
        form.field("Batch ID", batchId, "The id the batch is served and replayed under, returned in the TRANSACTION_ID"
                + " header and echoed in the callback to link-trak. Queueing the same id twice adds nothing. Blank or"
                + " unresolved gives an id that is stable for the message.");

        form.section("Content");
        form.field("Content Type", contentType, "Served with the batch.");
        form.field("Charset", charset, "Used when the listener writes the batch.");
        form.note("<html>The message is stored as it reaches this destination (the encoded content). It is served to"
                + " whoever calls the Pull-serve Listener; the destination itself delivers nothing.</html>");
    }

    @Override
    public String getConnectorName() {
        return new PullServeDispatcherProperties().getName();
    }

    @Override
    public ConnectorProperties getProperties() {
        PullServeDispatcherProperties props = new PullServeDispatcherProperties();
        props.setQueueName(FormBuilder.text(queueName).trim());
        props.setBatchId(FormBuilder.text(batchId).trim());
        props.setContentType(FormBuilder.text(contentType).trim());
        props.setCharset(FormBuilder.text(charset).trim());
        return props;
    }

    @Override
    public void setProperties(ConnectorProperties properties) {
        PullServeDispatcherProperties props = (PullServeDispatcherProperties) properties;
        queueName.setText(props.getQueueName());
        batchId.setText(props.getBatchId());
        contentType.setText(props.getContentType());
        charset.setText(props.getCharset());
    }

    @Override
    public ConnectorProperties getDefaults() {
        return new PullServeDispatcherProperties();
    }

    @Override
    public boolean checkProperties(ConnectorProperties properties, boolean highlight) {
        PullServeDispatcherProperties props = (PullServeDispatcherProperties) properties;
        if (props.getQueueName() == null || props.getQueueName().trim().isEmpty()) {
            if (highlight) {
                FormBuilder.invalid(queueName);
            }
            return false;
        }
        return true;
    }

    @Override
    public void resetInvalidProperties() {
        FormBuilder.valid(queueName);
    }
}
