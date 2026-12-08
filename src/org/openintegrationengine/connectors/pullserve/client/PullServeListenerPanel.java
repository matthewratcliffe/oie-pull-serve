/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.client;

import com.mirth.connect.client.ui.panels.connectors.ConnectorSettingsPanel;
import com.mirth.connect.donkey.model.channel.ConnectorProperties;

import org.openintegrationengine.connectors.pullserve.AckMode;
import org.openintegrationengine.connectors.pullserve.CallbackAuth;
import org.openintegrationengine.connectors.pullserve.ListenerAuth;
import org.openintegrationengine.connectors.pullserve.PullServeProtocol;
import org.openintegrationengine.connectors.pullserve.PullServeReceiverProperties;

import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JPasswordField;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;

/** The desktop Administrator's settings panel for the Pull-serve Listener. */
public class PullServeListenerPanel extends ConnectorSettingsPanel {

    private static final long serialVersionUID = 1L;

    private final JTextField host = FormBuilder.text(20);
    private final JTextField port = FormBuilder.text(8);
    private final JTextArea routes = FormBuilder.textArea(4);
    private final JComboBox<ListenerAuth> authType = FormBuilder.comboBox(ListenerAuth.values());
    private final JPasswordField apiKey = FormBuilder.password(30);
    private final JTextField basicUsername = FormBuilder.text(20);
    private final JPasswordField basicPassword = FormBuilder.password(20);
    private final JComboBox<AckMode> ackMode = FormBuilder.comboBox(AckMode.values());
    private final JTextField redeliverAfterMinutes = FormBuilder.text(8);
    private final JTextField retentionDays = FormBuilder.text(8);
    private final JTextField contentType = FormBuilder.text(25);
    private final JTextField charset = FormBuilder.text(12);
    private final JTextField emptyStatus = FormBuilder.text(6);
    private final JTextField emptyBody = FormBuilder.text(30);
    private final JCheckBox recordCalls = FormBuilder.checkBox("Record each call as a channel message");
    private final JTextField timeout = FormBuilder.text(8);
    private final JTextField callbackServerUrl = FormBuilder.text(35);
    private final JComboBox<CallbackAuth> callbackAuthType = FormBuilder.comboBox(CallbackAuth.values());
    private final JPasswordField callbackApiKey = FormBuilder.password(30);
    private final JPasswordField callbackHmacSecret = FormBuilder.password(30);
    private final JPasswordField callbackBearerToken = FormBuilder.password(30);
    private final JTextField callbackKeyStorePath = FormBuilder.text(30);
    private final JPasswordField callbackKeyStorePassword = FormBuilder.password(20);
    private final JTextField callbackKeyStoreType = FormBuilder.text(10);
    private final JTextField callbackTimeout = FormBuilder.text(8);

    public PullServeListenerPanel() {
        FormBuilder form = new FormBuilder(this);

        form.section("Listener Settings");
        form.field("Host", host, "Interface to listen on; 0.0.0.0 for all. TLS is the reverse proxy's job.");
        form.field("Port", port, null);
        JScrollPane routeScroll = FormBuilder.scroll(routes, 80);
        form.field("Routes", routeScroll, "One per line: /path queue [link-trak-callback-identifier]."
                + " GET /path serves the next batch, GET /path/{id} replays one, POST /path/{id}/ack confirms one."
                + " A queue's routes must agree on the callback identifier.");

        form.section("Callers");
        form.field("Expected Auth", authType, "What the pulling system presents.");
        form.field("API Key", apiKey, "Expected in X-Api-Key.");
        form.field("User Name", basicUsername, null);
        form.field("Password", basicPassword, null);

        form.section("Delivery");
        form.field("Counts as delivered", ackMode, "Mark served when read keeps the legacy behaviour. The other two"
                + " wait for the caller: a POST to {path}/{id}/ack, or the caller's next GET.");
        form.field("Serve again after (min)", redeliverAfterMinutes, "Explicit acknowledgement only: an unconfirmed"
                + " batch is served again, with the same id, after this long.");
        form.field("Replay Retention (days)", retentionDays, "How long delivered batches stay available by id.");
        form.field("Default Content Type", contentType, "Used when the batch carries none.");
        form.field("Charset", charset, null);
        form.field("Empty Queue Status", emptyStatus, "204, or 200 to answer the body below.");
        form.field("Empty Queue Body", emptyBody, "For example an empty XML document.");
        form.field("", recordCalls, "Each serve, replay and acknowledgement is also put through the channel.");
        form.field("Idle Timeout (ms)", timeout, "Idle timeout for a connection. 0 disables it.");

        form.section("Callback to link-trak");
        form.field("Server URL", callbackServerUrl, "link-trak's base address. Used for routes that name a callback"
                + " identifier: POST {server}/api/oie/callback/{identifier} once delivery is confirmed.");
        form.field("Auth Type", callbackAuthType, "The mode of the link-trak OIE callback step.");
        form.field("API Key", callbackApiKey, "Sent as X-Api-Key.");
        form.field("HMAC Secret", callbackHmacSecret, "Body signed as X-LinkTrak-Signature: sha256=<hex>.");
        form.field("Bearer Token", callbackBearerToken, "Authorization: Bearer <token>.");
        form.field("Key Store", callbackKeyStorePath, "mTLS: the client certificate file.");
        form.field("Key Store Password", callbackKeyStorePassword, null);
        form.field("Key Store Type", callbackKeyStoreType, null);
        form.field("Callback Timeout (ms)", callbackTimeout, null);

        authType.addActionListener(e -> updateEnabledState());
        callbackAuthType.addActionListener(e -> updateEnabledState());
        ackMode.addActionListener(e -> updateEnabledState());
        updateEnabledState();
    }

    private void updateEnabledState() {
        ListenerAuth auth = (ListenerAuth) authType.getSelectedItem();
        apiKey.setEnabled(auth == ListenerAuth.API_KEY);
        basicUsername.setEnabled(auth == ListenerAuth.BASIC);
        basicPassword.setEnabled(auth == ListenerAuth.BASIC);
        redeliverAfterMinutes.setEnabled(ackMode.getSelectedItem() == AckMode.EXPLICIT);
        CallbackAuth callback = (CallbackAuth) callbackAuthType.getSelectedItem();
        callbackApiKey.setEnabled(callback == CallbackAuth.API_KEY);
        callbackHmacSecret.setEnabled(callback == CallbackAuth.HMAC);
        callbackBearerToken.setEnabled(callback == CallbackAuth.OAUTH2_BEARER);
        callbackKeyStorePath.setEnabled(callback == CallbackAuth.MTLS);
        callbackKeyStorePassword.setEnabled(callback == CallbackAuth.MTLS);
        callbackKeyStoreType.setEnabled(callback == CallbackAuth.MTLS);
    }

    @Override
    public String getConnectorName() {
        return new PullServeReceiverProperties().getName();
    }

    @Override
    public ConnectorProperties getProperties() {
        PullServeReceiverProperties props = new PullServeReceiverProperties();
        props.getListenerConnectorProperties().setHost(FormBuilder.text(host).trim());
        props.getListenerConnectorProperties().setPort(FormBuilder.text(port).trim());
        props.setRoutes(FormBuilder.text(routes));
        props.setAuthType((ListenerAuth) authType.getSelectedItem());
        props.setApiKey(FormBuilder.read(apiKey));
        props.setBasicUsername(FormBuilder.text(basicUsername).trim());
        props.setBasicPassword(FormBuilder.read(basicPassword));
        props.setAckMode((AckMode) ackMode.getSelectedItem());
        props.setRedeliverAfterMinutes(FormBuilder.text(redeliverAfterMinutes).trim());
        props.setRetentionDays(FormBuilder.text(retentionDays).trim());
        props.setContentType(FormBuilder.text(contentType).trim());
        props.setCharset(FormBuilder.text(charset).trim());
        props.setEmptyStatus(FormBuilder.text(emptyStatus).trim());
        props.setEmptyBody(FormBuilder.text(emptyBody));
        props.setRecordCalls(recordCalls.isSelected());
        props.setTimeout(FormBuilder.text(timeout).trim());
        props.setCallbackServerUrl(FormBuilder.text(callbackServerUrl).trim());
        props.setCallbackAuthType((CallbackAuth) callbackAuthType.getSelectedItem());
        props.setCallbackApiKey(FormBuilder.read(callbackApiKey));
        props.setCallbackHmacSecret(FormBuilder.read(callbackHmacSecret));
        props.setCallbackBearerToken(FormBuilder.read(callbackBearerToken));
        props.setCallbackKeyStorePath(FormBuilder.text(callbackKeyStorePath).trim());
        props.setCallbackKeyStorePassword(FormBuilder.read(callbackKeyStorePassword));
        props.setCallbackKeyStoreType(FormBuilder.text(callbackKeyStoreType).trim());
        props.setCallbackTimeout(FormBuilder.text(callbackTimeout).trim());
        return props;
    }

    @Override
    public void setProperties(ConnectorProperties properties) {
        PullServeReceiverProperties props = (PullServeReceiverProperties) properties;
        host.setText(props.getListenerConnectorProperties().getHost());
        port.setText(props.getListenerConnectorProperties().getPort());
        routes.setText(props.getRoutes());
        authType.setSelectedItem(props.getAuthType() == null ? ListenerAuth.NONE : props.getAuthType());
        apiKey.setText(props.getApiKey());
        basicUsername.setText(props.getBasicUsername());
        basicPassword.setText(props.getBasicPassword());
        ackMode.setSelectedItem(props.getAckMode() == null ? AckMode.EXPLICIT : props.getAckMode());
        redeliverAfterMinutes.setText(props.getRedeliverAfterMinutes());
        retentionDays.setText(props.getRetentionDays());
        contentType.setText(props.getContentType());
        charset.setText(props.getCharset());
        emptyStatus.setText(props.getEmptyStatus());
        emptyBody.setText(props.getEmptyBody());
        recordCalls.setSelected(props.isRecordCalls());
        timeout.setText(props.getTimeout());
        callbackServerUrl.setText(props.getCallbackServerUrl());
        callbackAuthType.setSelectedItem(props.getCallbackAuthType() == null ? CallbackAuth.NONE : props.getCallbackAuthType());
        callbackApiKey.setText(props.getCallbackApiKey());
        callbackHmacSecret.setText(props.getCallbackHmacSecret());
        callbackBearerToken.setText(props.getCallbackBearerToken());
        callbackKeyStorePath.setText(props.getCallbackKeyStorePath());
        callbackKeyStorePassword.setText(props.getCallbackKeyStorePassword());
        callbackKeyStoreType.setText(props.getCallbackKeyStoreType());
        callbackTimeout.setText(props.getCallbackTimeout());
        updateEnabledState();
    }

    @Override
    public ConnectorProperties getDefaults() {
        return new PullServeReceiverProperties();
    }

    @Override
    public boolean checkProperties(ConnectorProperties properties, boolean highlight) {
        PullServeReceiverProperties props = (PullServeReceiverProperties) properties;
        boolean valid = true;
        String portText = props.getListenerConnectorProperties().getPort();
        if (portText == null || !(portText.contains("${") || portText.trim().matches("\\d{1,5}"))) {
            valid = flag(port, highlight);
        }
        String routeText = props.getRoutes();
        if (routeText == null || !routeText.contains("${")) {
            try {
                if (PullServeProtocol.parseRoutes(routeText).isEmpty()) {
                    valid = flag(routes, highlight);
                }
            } catch (IllegalArgumentException e) {
                valid = flag(routes, highlight);
            }
        }
        ListenerAuth auth = props.getAuthType();
        if (auth == ListenerAuth.API_KEY && blank(props.getApiKey())) {
            valid = flag(apiKey, highlight);
        }
        if (auth == ListenerAuth.BASIC && blank(props.getBasicUsername())) {
            valid = flag(basicUsername, highlight);
        }
        return valid;
    }

    @Override
    public void resetInvalidProperties() {
        FormBuilder.valid(port);
        FormBuilder.valid(routes);
        FormBuilder.valid(apiKey);
        FormBuilder.valid(basicUsername);
    }

    private static boolean flag(JComponent component, boolean highlight) {
        if (highlight) {
            FormBuilder.invalid(component);
        }
        return false;
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
