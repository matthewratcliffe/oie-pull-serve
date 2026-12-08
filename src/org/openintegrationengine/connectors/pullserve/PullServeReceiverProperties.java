/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import com.mirth.connect.donkey.model.channel.ConnectorProperties;
import com.mirth.connect.donkey.model.channel.ListenerConnectorProperties;
import com.mirth.connect.donkey.model.channel.ListenerConnectorPropertiesInterface;
import com.mirth.connect.donkey.model.channel.SourceConnectorProperties;
import com.mirth.connect.donkey.model.channel.SourceConnectorPropertiesInterface;
import com.mirth.connect.donkey.util.DonkeyElement;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Settings for the Pull-serve Listener: the HTTP endpoints that serve queued batches, who may call them, when a
 * served batch counts as delivered, and where the confirmation goes.
 *
 * <p>Serialised into the channel XML under this class's fully qualified name.
 */
public class PullServeReceiverProperties extends ConnectorProperties
        implements ListenerConnectorPropertiesInterface, SourceConnectorPropertiesInterface {

    private ListenerConnectorProperties listenerConnectorProperties;
    private SourceConnectorProperties sourceConnectorProperties;

    private String routes;
    private ListenerAuth authType;
    private String apiKey;
    private String basicUsername;
    private String basicPassword;
    private AckMode ackMode;
    private String redeliverAfterMinutes;
    private String retentionDays;
    private String contentType;
    private String charset;
    private String emptyStatus;
    private String emptyBody;
    private boolean recordCalls;
    private String timeout;

    private String callbackServerUrl;
    private CallbackAuth callbackAuthType;
    private String callbackApiKey;
    private String callbackHmacSecret;
    private String callbackBearerToken;
    private String callbackKeyStorePath;
    private String callbackKeyStorePassword;
    private String callbackKeyStoreType;
    private String callbackTimeout;

    public PullServeReceiverProperties() {
        listenerConnectorProperties = new ListenerConnectorProperties("8086");
        // A GET has nothing to answer from the channel: the listener answers from the ledger.
        sourceConnectorProperties = new SourceConnectorProperties(SourceConnectorProperties.RESPONSE_NONE);

        routes = "/serve queue-name";
        authType = ListenerAuth.API_KEY;
        apiKey = "";
        basicUsername = "";
        basicPassword = "";
        ackMode = AckMode.EXPLICIT;
        redeliverAfterMinutes = "60";
        retentionDays = "30";
        contentType = "application/xml";
        charset = "UTF-8";
        emptyStatus = "204";
        emptyBody = "";
        recordCalls = true;
        timeout = "30000";

        callbackServerUrl = "https://";
        callbackAuthType = CallbackAuth.HMAC;
        callbackApiKey = "";
        callbackHmacSecret = "";
        callbackBearerToken = "";
        callbackKeyStorePath = "";
        callbackKeyStorePassword = "";
        callbackKeyStoreType = "PKCS12";
        callbackTimeout = "30000";
    }

    @Override
    public String getProtocol() {
        return "PULLSERVE";
    }

    /** Must match the name in source.xml exactly. */
    @Override
    public String getName() {
        return "Pull-serve Listener";
    }

    @Override
    public String toFormattedString() {
        return "ROUTES: " + routes + "\nAUTH: " + authType + "\nACK: " + ackMode;
    }

    @Override
    public ListenerConnectorProperties getListenerConnectorProperties() {
        return listenerConnectorProperties;
    }

    @Override
    public SourceConnectorProperties getSourceConnectorProperties() {
        return sourceConnectorProperties;
    }

    @Override
    public boolean canBatch() {
        return false;
    }

    /** One per line: {@code /path queue [callback-identifier]}. */
    public String getRoutes() { return routes; }
    public void setRoutes(String routes) { this.routes = routes; }
    public ListenerAuth getAuthType() { return authType; }
    public void setAuthType(ListenerAuth authType) { this.authType = authType; }
    public String getApiKey() { return apiKey; }
    public void setApiKey(String apiKey) { this.apiKey = apiKey; }
    public String getBasicUsername() { return basicUsername; }
    public void setBasicUsername(String basicUsername) { this.basicUsername = basicUsername; }
    public String getBasicPassword() { return basicPassword; }
    public void setBasicPassword(String basicPassword) { this.basicPassword = basicPassword; }
    public AckMode getAckMode() { return ackMode; }
    public void setAckMode(AckMode ackMode) { this.ackMode = ackMode; }
    /** Explicit mode: an unacknowledged batch is served again after this long. */
    public String getRedeliverAfterMinutes() { return redeliverAfterMinutes; }
    public void setRedeliverAfterMinutes(String redeliverAfterMinutes) { this.redeliverAfterMinutes = redeliverAfterMinutes; }
    /** How long a delivered batch stays available for replay by id. */
    public String getRetentionDays() { return retentionDays; }
    public void setRetentionDays(String retentionDays) { this.retentionDays = retentionDays; }
    /** Used when the batch carries none. */
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    public String getCharset() { return charset; }
    public void setCharset(String charset) { this.charset = charset; }
    /** The status for an empty queue: 204, or 200 with {@link #getEmptyBody()}. */
    public String getEmptyStatus() { return emptyStatus; }
    public void setEmptyStatus(String emptyStatus) { this.emptyStatus = emptyStatus; }
    public String getEmptyBody() { return emptyBody; }
    public void setEmptyBody(String emptyBody) { this.emptyBody = emptyBody; }
    /** Whether each served, replayed or acknowledged batch is also dispatched into the channel as an audit message. */
    public boolean isRecordCalls() { return recordCalls; }
    public void setRecordCalls(boolean recordCalls) { this.recordCalls = recordCalls; }
    public String getTimeout() { return timeout; }
    public void setTimeout(String timeout) { this.timeout = timeout; }
    public String getCallbackServerUrl() { return callbackServerUrl; }
    public void setCallbackServerUrl(String callbackServerUrl) { this.callbackServerUrl = callbackServerUrl; }
    public CallbackAuth getCallbackAuthType() { return callbackAuthType; }
    public void setCallbackAuthType(CallbackAuth callbackAuthType) { this.callbackAuthType = callbackAuthType; }
    public String getCallbackApiKey() { return callbackApiKey; }
    public void setCallbackApiKey(String callbackApiKey) { this.callbackApiKey = callbackApiKey; }
    public String getCallbackHmacSecret() { return callbackHmacSecret; }
    public void setCallbackHmacSecret(String callbackHmacSecret) { this.callbackHmacSecret = callbackHmacSecret; }
    public String getCallbackBearerToken() { return callbackBearerToken; }
    public void setCallbackBearerToken(String callbackBearerToken) { this.callbackBearerToken = callbackBearerToken; }
    public String getCallbackKeyStorePath() { return callbackKeyStorePath; }
    public void setCallbackKeyStorePath(String callbackKeyStorePath) { this.callbackKeyStorePath = callbackKeyStorePath; }
    public String getCallbackKeyStorePassword() { return callbackKeyStorePassword; }
    public void setCallbackKeyStorePassword(String callbackKeyStorePassword) { this.callbackKeyStorePassword = callbackKeyStorePassword; }
    public String getCallbackKeyStoreType() { return callbackKeyStoreType; }
    public void setCallbackKeyStoreType(String callbackKeyStoreType) { this.callbackKeyStoreType = callbackKeyStoreType; }
    public String getCallbackTimeout() { return callbackTimeout; }
    public void setCallbackTimeout(String callbackTimeout) { this.callbackTimeout = callbackTimeout; }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof PullServeReceiverProperties)) {
            return false;
        }
        PullServeReceiverProperties o = (PullServeReceiverProperties) obj;
        return Objects.equals(listenerConnectorProperties.getHost(), o.listenerConnectorProperties.getHost())
                && Objects.equals(listenerConnectorProperties.getPort(), o.listenerConnectorProperties.getPort())
                && Objects.equals(sourceConnectorProperties, o.sourceConnectorProperties)
                && Objects.equals(routes, o.routes) && authType == o.authType && Objects.equals(apiKey, o.apiKey)
                && Objects.equals(basicUsername, o.basicUsername) && Objects.equals(basicPassword, o.basicPassword)
                && ackMode == o.ackMode && Objects.equals(redeliverAfterMinutes, o.redeliverAfterMinutes)
                && Objects.equals(retentionDays, o.retentionDays) && Objects.equals(contentType, o.contentType)
                && Objects.equals(charset, o.charset) && Objects.equals(emptyStatus, o.emptyStatus)
                && Objects.equals(emptyBody, o.emptyBody) && recordCalls == o.recordCalls
                && Objects.equals(timeout, o.timeout)
                && Objects.equals(callbackServerUrl, o.callbackServerUrl) && callbackAuthType == o.callbackAuthType
                && Objects.equals(callbackApiKey, o.callbackApiKey) && Objects.equals(callbackHmacSecret, o.callbackHmacSecret)
                && Objects.equals(callbackBearerToken, o.callbackBearerToken)
                && Objects.equals(callbackKeyStorePath, o.callbackKeyStorePath)
                && Objects.equals(callbackKeyStorePassword, o.callbackKeyStorePassword)
                && Objects.equals(callbackKeyStoreType, o.callbackKeyStoreType)
                && Objects.equals(callbackTimeout, o.callbackTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(routes, authType, ackMode,
                listenerConnectorProperties == null ? null : listenerConnectorProperties.getPort());
    }

    @Override
    public void migrate3_0_1(DonkeyElement element) {
    }

    @Override
    public void migrate3_0_2(DonkeyElement element) {
    }

    /** Usage statistics: shape only, never a host, port, route, queue or secret. */
    @Override
    public Map<String, Object> getPurgedProperties() {
        Map<String, Object> purged = new LinkedHashMap<String, Object>();
        purged.put("authType", authType == null ? null : authType.name());
        purged.put("ackMode", ackMode == null ? null : ackMode.name());
        purged.put("callbackAuthType", callbackAuthType == null ? null : callbackAuthType.name());
        purged.put("recordCalls", recordCalls);
        purged.put("sourceConnectorProperties", sourceConnectorProperties.getPurgedProperties());
        return purged;
    }
}
