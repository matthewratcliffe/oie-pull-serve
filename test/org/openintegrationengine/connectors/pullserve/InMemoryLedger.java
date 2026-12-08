/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The ledger contract over a map, with the same compare-and-set rules as the JDBC one. Not thread safe on purpose: tests drive it. */
final class InMemoryLedger implements BatchLedger {

    private final Map<String, Batch> rows = new LinkedHashMap<String, Batch>();
    /** When set, the next markServed loses the race, as if another node had served the batch first. */
    boolean loseNextServe;

    private static String key(String queue, String id) {
        return queue + "|" + id;
    }

    @Override
    public boolean enqueue(Batch b) {
        if (rows.containsKey(key(b.getQueue(), b.getBatchId()))) {
            return false;
        }
        Batch row = b.copy();
        row.setState(BatchState.QUEUED);
        rows.put(key(b.getQueue(), b.getBatchId()), row);
        return true;
    }

    @Override
    public Batch find(String queue, String batchId) {
        Batch row = rows.get(key(queue, batchId));
        return row == null ? null : row.copy();
    }

    private List<Batch> sorted(String queue, BatchState state) {
        List<Batch> list = new ArrayList<Batch>();
        for (Batch row : rows.values()) {
            if (row.getQueue().equals(queue) && row.getState() == state) {
                list.add(row);
            }
        }
        Collections.sort(list, Comparator.comparingLong(Batch::getQueuedAt).thenComparing(Batch::getBatchId));
        return list;
    }

    @Override
    public Batch oldestQueued(String queue) {
        List<Batch> list = sorted(queue, BatchState.QUEUED);
        return list.isEmpty() ? null : list.get(0).copy();
    }

    @Override
    public Batch oldestServedBefore(String queue, long servedBefore) {
        for (Batch row : sorted(queue, BatchState.SERVED)) {
            if (row.getServedAt() < servedBefore) {
                return row.copy();
            }
        }
        return null;
    }

    @Override
    public List<Batch> served(String queue) {
        List<Batch> copies = new ArrayList<Batch>();
        for (Batch row : sorted(queue, BatchState.SERVED)) {
            copies.add(row.copy());
        }
        return copies;
    }

    @Override
    public boolean markServed(String queue, String batchId, BatchState expectedState, int expectedServeCount, long now,
            String clientTransactionId, boolean callbackPending) {
        Batch row = rows.get(key(queue, batchId));
        if (loseNextServe) {
            loseNextServe = false;
            if (row != null) {
                row.setState(BatchState.SERVED);
                row.setServeCount(row.getServeCount() + 1);
                row.setServedAt(now);
            }
            return false;
        }
        if (row == null || row.getState() != expectedState || row.getServeCount() != expectedServeCount) {
            return false;
        }
        row.setState(BatchState.SERVED);
        row.setServedAt(now);
        row.setServeCount(row.getServeCount() + 1);
        row.setClientTransactionId(clientTransactionId);
        if (callbackPending) {
            row.setCallbackState(Batch.CALLBACK_PENDING);
            row.setCallbackLeaseUntil(0);
        }
        return true;
    }

    @Override
    public boolean markAcknowledged(String queue, String batchId, long now, boolean callbackPending) {
        Batch row = rows.get(key(queue, batchId));
        if (row == null || row.getState() != BatchState.SERVED) {
            return false;
        }
        row.setState(BatchState.ACKNOWLEDGED);
        row.setAcknowledgedAt(now);
        if (callbackPending) {
            row.setCallbackState(Batch.CALLBACK_PENDING);
            row.setCallbackLeaseUntil(0);
        }
        return true;
    }

    @Override
    public void countReplay(String queue, String batchId) {
        Batch row = rows.get(key(queue, batchId));
        row.setReplayCount(row.getReplayCount() + 1);
    }

    @Override
    public List<Batch> pendingCallbacks(List<String> queues, long now, int limit) {
        List<Batch> due = new ArrayList<Batch>();
        for (Batch row : rows.values()) {
            if (queues.contains(row.getQueue()) && Batch.CALLBACK_PENDING.equals(row.getCallbackState())
                    && row.getCallbackLeaseUntil() <= now) {
                due.add(row.copy());
            }
        }
        Collections.sort(due, Comparator.comparingLong(Batch::getQueuedAt).thenComparing(Batch::getBatchId));
        return due.size() > limit ? due.subList(0, limit) : due;
    }

    @Override
    public boolean leaseCallback(String queue, String batchId, long now, long leaseUntil) {
        Batch row = rows.get(key(queue, batchId));
        if (row == null || !Batch.CALLBACK_PENDING.equals(row.getCallbackState()) || row.getCallbackLeaseUntil() > now) {
            return false;
        }
        row.setCallbackLeaseUntil(leaseUntil);
        row.setCallbackAttempts(row.getCallbackAttempts() + 1);
        return true;
    }

    @Override
    public void callbackDone(String queue, String batchId) {
        Batch row = rows.get(key(queue, batchId));
        row.setCallbackState(Batch.CALLBACK_DONE);
        row.setCallbackError(null);
    }

    @Override
    public void callbackFailed(String queue, String batchId, String error, long retryAt) {
        Batch row = rows.get(key(queue, batchId));
        if (Batch.CALLBACK_PENDING.equals(row.getCallbackState())) {
            row.setCallbackError(error);
            row.setCallbackLeaseUntil(retryAt);
        }
    }

    @Override
    public int purge(List<String> queues, long before, boolean servedIsFinal) {
        int removed = 0;
        for (String k : new ArrayList<String>(rows.keySet())) {
            Batch row = rows.get(k);
            boolean old = row.getState() == BatchState.ACKNOWLEDGED && row.getAcknowledgedAt() < before
                    || servedIsFinal && row.getState() == BatchState.SERVED && row.getServedAt() < before;
            if (queues.contains(row.getQueue()) && !Batch.CALLBACK_PENDING.equals(row.getCallbackState()) && old) {
                rows.remove(k);
                removed++;
            }
        }
        return removed;
    }
}
