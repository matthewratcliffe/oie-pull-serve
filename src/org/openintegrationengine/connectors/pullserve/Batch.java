/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** One row of the ledger. Times are epoch milliseconds; zero means not yet. */
public final class Batch {

    public static final String CALLBACK_NONE = "NONE";
    public static final String CALLBACK_PENDING = "PENDING";
    public static final String CALLBACK_DONE = "DONE";

    private String queue;
    private String batchId;
    private BatchState state = BatchState.QUEUED;
    private String contentType;
    private String payload;
    private String channelId;
    private long messageId;
    private long queuedAt;
    private long servedAt;
    private long acknowledgedAt;
    private int serveCount;
    private int replayCount;
    private String clientTransactionId;
    private String callbackState = CALLBACK_NONE;
    private int callbackAttempts;
    private long callbackLeaseUntil;
    private String callbackError;

    public String getQueue() { return queue; }
    public void setQueue(String queue) { this.queue = queue; }
    public String getBatchId() { return batchId; }
    public void setBatchId(String batchId) { this.batchId = batchId; }
    public BatchState getState() { return state; }
    public void setState(BatchState state) { this.state = state; }
    public String getContentType() { return contentType; }
    public void setContentType(String contentType) { this.contentType = contentType; }
    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }
    public String getChannelId() { return channelId; }
    public void setChannelId(String channelId) { this.channelId = channelId; }
    public long getMessageId() { return messageId; }
    public void setMessageId(long messageId) { this.messageId = messageId; }
    public long getQueuedAt() { return queuedAt; }
    public void setQueuedAt(long queuedAt) { this.queuedAt = queuedAt; }
    public long getServedAt() { return servedAt; }
    public void setServedAt(long servedAt) { this.servedAt = servedAt; }
    public long getAcknowledgedAt() { return acknowledgedAt; }
    public void setAcknowledgedAt(long acknowledgedAt) { this.acknowledgedAt = acknowledgedAt; }
    public int getServeCount() { return serveCount; }
    public void setServeCount(int serveCount) { this.serveCount = serveCount; }
    public int getReplayCount() { return replayCount; }
    public void setReplayCount(int replayCount) { this.replayCount = replayCount; }
    public String getClientTransactionId() { return clientTransactionId; }
    public void setClientTransactionId(String clientTransactionId) { this.clientTransactionId = clientTransactionId; }
    public String getCallbackState() { return callbackState; }
    public void setCallbackState(String callbackState) { this.callbackState = callbackState; }
    public int getCallbackAttempts() { return callbackAttempts; }
    public void setCallbackAttempts(int callbackAttempts) { this.callbackAttempts = callbackAttempts; }
    public long getCallbackLeaseUntil() { return callbackLeaseUntil; }
    public void setCallbackLeaseUntil(long callbackLeaseUntil) { this.callbackLeaseUntil = callbackLeaseUntil; }
    public String getCallbackError() { return callbackError; }
    public void setCallbackError(String callbackError) { this.callbackError = callbackError; }

    /** A copy, so a ledger can hand out rows without exposing its own. */
    public Batch copy() {
        Batch b = new Batch();
        b.queue = queue; b.batchId = batchId; b.state = state; b.contentType = contentType; b.payload = payload;
        b.channelId = channelId; b.messageId = messageId; b.queuedAt = queuedAt; b.servedAt = servedAt;
        b.acknowledgedAt = acknowledgedAt; b.serveCount = serveCount; b.replayCount = replayCount;
        b.clientTransactionId = clientTransactionId; b.callbackState = callbackState;
        b.callbackAttempts = callbackAttempts; b.callbackLeaseUntil = callbackLeaseUntil; b.callbackError = callbackError;
        return b;
    }
}
