/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import java.util.List;

/**
 * The serve, replay and acknowledge rules, over any {@link BatchLedger}. No HTTP and no engine classes, so the
 * state machine is tested on its own.
 */
public final class ServeEngine {

    private static final int MAX_CLAIM_ATTEMPTS = 8;

    private final BatchLedger ledger;
    private final AckMode mode;
    private final long redeliverAfterMillis;

    public ServeEngine(BatchLedger ledger, AckMode mode, long redeliverAfterMillis) {
        this.ledger = ledger;
        this.mode = mode == null ? AckMode.ON_READ : mode;
        this.redeliverAfterMillis = Math.max(0, redeliverAfterMillis);
    }

    /**
     * The next batch for a collection request. Another node can take the oldest batch between the read and the
     * claim; then the next one is tried, so a batch is never served twice at once.
     */
    public ServeResult serve(Route route, String clientTransactionId, long now) throws LedgerException {
        int acknowledged = 0;
        if (mode == AckMode.NEXT_CALL) {
            for (Batch previous : ledger.served(route.getQueue())) {
                if (ledger.markAcknowledged(route.getQueue(), previous.getBatchId(), now, route.hasCallback())) {
                    acknowledged++;
                }
            }
        }
        for (int attempt = 0; attempt < MAX_CLAIM_ATTEMPTS; attempt++) {
            Batch candidate = null;
            if (mode == AckMode.EXPLICIT) {
                candidate = ledger.oldestServedBefore(route.getQueue(), now - redeliverAfterMillis);
            }
            if (candidate == null) {
                candidate = ledger.oldestQueued(route.getQueue());
            }
            if (candidate == null) {
                return new ServeResult(ServeResult.Kind.EMPTY, null, false, acknowledged);
            }
            boolean callbackPending = mode == AckMode.ON_READ && route.hasCallback();
            if (ledger.markServed(route.getQueue(), candidate.getBatchId(), candidate.getState(), candidate.getServeCount(),
                    now, clientTransactionId, callbackPending)) {
                Batch served = candidate.copy();
                served.setState(BatchState.SERVED);
                served.setServedAt(now);
                served.setServeCount(candidate.getServeCount() + 1);
                served.setClientTransactionId(clientTransactionId);
                return new ServeResult(ServeResult.Kind.BATCH, served, false, acknowledged);
            }
        }
        // Heavy contention: say nothing is ready rather than spin; the caller polls again.
        return new ServeResult(ServeResult.Kind.EMPTY, null, false, acknowledged);
    }

    /** A previous batch again, by id. A batch that has never been served is not a previous batch. */
    public ServeResult replay(Route route, String batchId) throws LedgerException {
        Batch batch = ledger.find(route.getQueue(), batchId);
        if (batch == null || batch.getState() == BatchState.QUEUED) {
            return new ServeResult(ServeResult.Kind.NOT_FOUND, null, true, 0);
        }
        ledger.countReplay(route.getQueue(), batchId);
        return new ServeResult(ServeResult.Kind.BATCH, batch, true, 0);
    }

    /** The caller's confirmation. Idempotent: confirming twice is the same as once. */
    public ServeResult acknowledge(Route route, String batchId, long now) throws LedgerException {
        Batch batch = ledger.find(route.getQueue(), batchId);
        if (batch == null) {
            return new ServeResult(ServeResult.Kind.NOT_FOUND, null, false, 0);
        }
        if (batch.getState() == BatchState.ACKNOWLEDGED) {
            return new ServeResult(ServeResult.Kind.ALREADY_ACKNOWLEDGED, batch, false, 0);
        }
        if (batch.getState() == BatchState.QUEUED) {
            return new ServeResult(ServeResult.Kind.NOT_SERVED, batch, false, 0);
        }
        boolean callbackPending = mode != AckMode.ON_READ && route.hasCallback();
        if (ledger.markAcknowledged(route.getQueue(), batchId, now, callbackPending)) {
            Batch acked = batch.copy();
            acked.setState(BatchState.ACKNOWLEDGED);
            acked.setAcknowledgedAt(now);
            return new ServeResult(ServeResult.Kind.ACKNOWLEDGED, acked, false, 0);
        }
        // Lost a race with another acknowledge: that is still success.
        Batch current = ledger.find(route.getQueue(), batchId);
        return new ServeResult(current != null && current.getState() == BatchState.ACKNOWLEDGED
                ? ServeResult.Kind.ALREADY_ACKNOWLEDGED : ServeResult.Kind.NOT_SERVED, current, false, 0);
    }

    /** The queues' rows older than the retention that can go. */
    public int purge(List<String> queues, long before) throws LedgerException {
        return ledger.purge(queues, before, mode == AckMode.ON_READ);
    }
}
