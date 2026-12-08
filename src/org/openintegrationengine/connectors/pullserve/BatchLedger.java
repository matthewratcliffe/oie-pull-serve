/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import java.util.List;

/**
 * The persisted record of batches. Every state change is a compare-and-set, so any number of engine
 * nodes can share one ledger and a batch is served or acknowledged by exactly one of them.
 */
public interface BatchLedger {

    /** Adds a QUEUED batch. False, and no change, when (queue, batch id) already exists: queueing is idempotent. */
    boolean enqueue(Batch batch) throws LedgerException;

    /** The batch, or null. */
    Batch find(String queue, String batchId) throws LedgerException;

    /** The oldest QUEUED batch of the queue, or null. */
    Batch oldestQueued(String queue) throws LedgerException;

    /** The oldest SERVED batch last served before the cutoff, or null. */
    Batch oldestServedBefore(String queue, long servedBefore) throws LedgerException;

    /** Every SERVED batch of the queue, oldest first. */
    List<Batch> served(String queue) throws LedgerException;

    /**
     * QUEUED or SERVED to SERVED, only if the row still has the expected state and serve count.
     *
     * @param callbackPending true when serving is what confirms delivery (legacy mode)
     * @return false when another caller got there first
     */
    boolean markServed(String queue, String batchId, BatchState expectedState, int expectedServeCount, long now,
            String clientTransactionId, boolean callbackPending) throws LedgerException;

    /** SERVED to ACKNOWLEDGED, only if the row is SERVED. False when it was not. */
    boolean markAcknowledged(String queue, String batchId, long now, boolean callbackPending) throws LedgerException;

    /** Counts a replay (no state change). */
    void countReplay(String queue, String batchId) throws LedgerException;

    /** Batches whose callback is pending and whose lease has lapsed, oldest first. */
    List<Batch> pendingCallbacks(List<String> queues, long now, int limit) throws LedgerException;

    /** Takes the callback lease; false when another node holds it. */
    boolean leaseCallback(String queue, String batchId, long now, long leaseUntil) throws LedgerException;

    void callbackDone(String queue, String batchId) throws LedgerException;

    /** Records a failed attempt and holds the next attempt back until {@code retryAt}. */
    void callbackFailed(String queue, String batchId, String error, long retryAt) throws LedgerException;

    /**
     * Deletes ACKNOWLEDGED rows, and SERVED rows too when serving is final (legacy mode), whose last change is
     * before the cutoff. A row whose callback is still pending is never deleted.
     */
    int purge(List<String> queues, long before, boolean servedIsFinal) throws LedgerException;
}
