/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import org.openintegrationengine.connectors.pullserve.Batch;
import org.openintegrationengine.connectors.pullserve.BatchLedger;
import org.openintegrationengine.connectors.pullserve.BatchState;
import org.openintegrationengine.connectors.pullserve.LedgerException;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The ledger in the engine's own database, so every engine node sharing that database shares one ledger, it
 * survives restarts, and it is backed up with everything else.
 *
 * <p>Every transition is a single UPDATE guarded by the state the caller read (compare-and-set), so two nodes
 * racing for the same batch cannot both win. Plain portable SQL: no sequences, no LIMIT, no row locks.
 */
public class JdbcBatchLedger implements BatchLedger {

    private static final String META = "QUEUE_NAME, BATCH_ID, STATE, CONTENT_TYPE, CHANNEL_ID, MESSAGE_ID, QUEUED_AT, SERVED_AT,"
            + " ACKNOWLEDGED_AT, SERVE_COUNT, REPLAY_COUNT, CLIENT_TX_ID, CALLBACK_STATE, CALLBACK_ATTEMPTS,"
            + " CALLBACK_LEASE_UNTIL, CALLBACK_ERROR";
    private static final String ALL = META + ", PAYLOAD";
    private static final String PENDING = "CALLBACK_STATE = 'PENDING', CALLBACK_LEASE_UNTIL = 0";

    private final ConnectionSource connections;
    private final String databaseType;
    private volatile boolean ready;

    public JdbcBatchLedger(ConnectionSource connections, String databaseType) {
        this.connections = connections;
        this.databaseType = databaseType;
    }

    /** Creates the table when it is not there. Safe to call from several nodes at once. */
    public void ensureSchema() throws LedgerException {
        if (ready) {
            return;
        }
        synchronized (this) {
            if (ready) {
                return;
            }
            try (Connection c = connections.open()) {
                if (!exists(c)) {
                    for (String ddl : LedgerSchema.create(databaseType)) {
                        try (Statement s = c.createStatement()) {
                            s.execute(ddl);
                        } catch (SQLException e) {
                            // Another node created it between the check and the create.
                            if (!exists(c)) {
                                throw e;
                            }
                        }
                    }
                }
                ready = true;
            } catch (SQLException e) {
                throw new LedgerException("Could not prepare the " + LedgerSchema.TABLE + " table", e);
            }
        }
    }

    private static boolean exists(Connection c) {
        try (Statement s = c.createStatement()) {
            s.executeQuery("SELECT 1 FROM " + LedgerSchema.TABLE + " WHERE 1 = 0").close();
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    @Override
    public boolean enqueue(Batch b) throws LedgerException {
        ensureSchema();
        String sql = "INSERT INTO " + LedgerSchema.TABLE + " (" + ALL + ") VALUES (?, ?, 'QUEUED', ?, ?, ?, ?, 0, 0, 0, 0, NULL,"
                + " 'NONE', 0, 0, NULL, ?)";
        try (Connection c = connections.open()) {
            try (PreparedStatement p = c.prepareStatement(sql)) {
                p.setString(1, b.getQueue());
                p.setString(2, b.getBatchId());
                p.setString(3, b.getContentType());
                p.setString(4, b.getChannelId());
                p.setLong(5, b.getMessageId());
                p.setLong(6, b.getQueuedAt());
                p.setString(7, b.getPayload());
                return p.executeUpdate() == 1;
            } catch (SQLException e) {
                // A duplicate key is the idempotent case; anything else must not look like one.
                if (find(c, b.getQueue(), b.getBatchId(), false) != null) {
                    return false;
                }
                throw e;
            }
        } catch (SQLException e) {
            throw new LedgerException("Could not queue batch " + b.getBatchId(), e);
        }
    }

    @Override
    public Batch find(String queue, String batchId) throws LedgerException {
        ensureSchema();
        try (Connection c = connections.open()) {
            return find(c, queue, batchId, true);
        } catch (SQLException e) {
            throw new LedgerException("Could not read batch " + batchId, e);
        }
    }

    private Batch find(Connection c, String queue, String batchId, boolean withPayload) throws SQLException {
        String sql = "SELECT " + (withPayload ? ALL : META) + " FROM " + LedgerSchema.TABLE + " WHERE QUEUE_NAME = ? AND BATCH_ID = ?";
        try (PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, queue);
            p.setString(2, batchId);
            try (ResultSet r = p.executeQuery()) {
                return r.next() ? map(r, withPayload) : null;
            }
        }
    }

    @Override
    public Batch oldestQueued(String queue) throws LedgerException {
        return first("SELECT " + ALL + " FROM " + LedgerSchema.TABLE + " WHERE QUEUE_NAME = ? AND STATE = 'QUEUED'"
                + " ORDER BY QUEUED_AT, BATCH_ID", true, queue);
    }

    @Override
    public Batch oldestServedBefore(String queue, long servedBefore) throws LedgerException {
        return first("SELECT " + ALL + " FROM " + LedgerSchema.TABLE + " WHERE QUEUE_NAME = ? AND STATE = 'SERVED'"
                + " AND SERVED_AT < ? ORDER BY QUEUED_AT, BATCH_ID", true, queue, servedBefore);
    }

    private Batch first(String sql, boolean withPayload, Object... args) throws LedgerException {
        List<Batch> rows = query(sql, withPayload, 1, args);
        return rows.isEmpty() ? null : rows.get(0);
    }

    @Override
    public List<Batch> served(String queue) throws LedgerException {
        return query("SELECT " + META + " FROM " + LedgerSchema.TABLE + " WHERE QUEUE_NAME = ? AND STATE = 'SERVED'"
                + " ORDER BY QUEUED_AT, BATCH_ID", false, 0, queue);
    }

    @Override
    public boolean markServed(String queue, String batchId, BatchState expectedState, int expectedServeCount, long now,
            String clientTransactionId, boolean callbackPending) throws LedgerException {
        String sql = "UPDATE " + LedgerSchema.TABLE + " SET STATE = 'SERVED', SERVED_AT = ?, SERVE_COUNT = SERVE_COUNT + 1,"
                + " CLIENT_TX_ID = ?" + (callbackPending ? ", " + PENDING : "")
                + " WHERE QUEUE_NAME = ? AND BATCH_ID = ? AND STATE = ? AND SERVE_COUNT = ?";
        return update(sql, now, clientTransactionId, queue, batchId, expectedState.name(), expectedServeCount) == 1;
    }

    @Override
    public boolean markAcknowledged(String queue, String batchId, long now, boolean callbackPending) throws LedgerException {
        String sql = "UPDATE " + LedgerSchema.TABLE + " SET STATE = 'ACKNOWLEDGED', ACKNOWLEDGED_AT = ?"
                + (callbackPending ? ", " + PENDING : "") + " WHERE QUEUE_NAME = ? AND BATCH_ID = ? AND STATE = 'SERVED'";
        return update(sql, now, queue, batchId) == 1;
    }

    @Override
    public void countReplay(String queue, String batchId) throws LedgerException {
        update("UPDATE " + LedgerSchema.TABLE + " SET REPLAY_COUNT = REPLAY_COUNT + 1 WHERE QUEUE_NAME = ? AND BATCH_ID = ?",
                queue, batchId);
    }

    @Override
    public List<Batch> pendingCallbacks(List<String> queues, long now, int limit) throws LedgerException {
        if (queues.isEmpty()) {
            return Collections.emptyList();
        }
        List<Object> args = new ArrayList<Object>();
        args.add(now);
        args.addAll(queues);
        return query("SELECT " + META + " FROM " + LedgerSchema.TABLE + " WHERE CALLBACK_STATE = 'PENDING'"
                + " AND CALLBACK_LEASE_UNTIL <= ? AND QUEUE_NAME IN (" + marks(queues.size()) + ") ORDER BY QUEUED_AT, BATCH_ID",
                false, limit, args.toArray());
    }

    @Override
    public boolean leaseCallback(String queue, String batchId, long now, long leaseUntil) throws LedgerException {
        return update("UPDATE " + LedgerSchema.TABLE + " SET CALLBACK_LEASE_UNTIL = ?, CALLBACK_ATTEMPTS = CALLBACK_ATTEMPTS + 1"
                + " WHERE QUEUE_NAME = ? AND BATCH_ID = ? AND CALLBACK_STATE = 'PENDING' AND CALLBACK_LEASE_UNTIL <= ?",
                leaseUntil, queue, batchId, now) == 1;
    }

    @Override
    public void callbackDone(String queue, String batchId) throws LedgerException {
        update("UPDATE " + LedgerSchema.TABLE + " SET CALLBACK_STATE = 'DONE', CALLBACK_ERROR = NULL"
                + " WHERE QUEUE_NAME = ? AND BATCH_ID = ?", queue, batchId);
    }

    @Override
    public void callbackFailed(String queue, String batchId, String error, long retryAt) throws LedgerException {
        String text = error == null ? null : error.length() > 500 ? error.substring(0, 500) : error;
        update("UPDATE " + LedgerSchema.TABLE + " SET CALLBACK_ERROR = ?, CALLBACK_LEASE_UNTIL = ?"
                + " WHERE QUEUE_NAME = ? AND BATCH_ID = ? AND CALLBACK_STATE = 'PENDING'", text, retryAt, queue, batchId);
    }

    @Override
    public int purge(List<String> queues, long before, boolean servedIsFinal) throws LedgerException {
        if (queues.isEmpty()) {
            return 0;
        }
        List<Object> args = new ArrayList<Object>(queues);
        args.add(before);
        String served = "";
        if (servedIsFinal) {
            args.add(before);
            served = " OR (STATE = 'SERVED' AND SERVED_AT < ?)";
        }
        return update("DELETE FROM " + LedgerSchema.TABLE + " WHERE QUEUE_NAME IN (" + marks(queues.size()) + ")"
                + " AND CALLBACK_STATE <> 'PENDING' AND ((STATE = 'ACKNOWLEDGED' AND ACKNOWLEDGED_AT < ?)" + served + ")",
                args.toArray());
    }

    private static String marks(int count) {
        StringBuilder marks = new StringBuilder();
        for (int i = 0; i < count; i++) {
            marks.append(i == 0 ? "?" : ", ?");
        }
        return marks.toString();
    }

    private int update(String sql, Object... args) throws LedgerException {
        ensureSchema();
        try (Connection c = connections.open(); PreparedStatement p = c.prepareStatement(sql)) {
            bind(p, args);
            return p.executeUpdate();
        } catch (SQLException e) {
            throw new LedgerException("Ledger update failed", e);
        }
    }

    private List<Batch> query(String sql, boolean withPayload, int limit, Object... args) throws LedgerException {
        ensureSchema();
        try (Connection c = connections.open(); PreparedStatement p = c.prepareStatement(sql)) {
            bind(p, args);
            if (limit > 0) {
                p.setMaxRows(limit);
            }
            List<Batch> rows = new ArrayList<Batch>();
            try (ResultSet r = p.executeQuery()) {
                while (r.next()) {
                    rows.add(map(r, withPayload));
                }
            }
            return rows;
        } catch (SQLException e) {
            throw new LedgerException("Ledger read failed", e);
        }
    }

    private static void bind(PreparedStatement p, Object[] args) throws SQLException {
        for (int i = 0; i < args.length; i++) {
            Object value = args[i];
            if (value instanceof Long) {
                p.setLong(i + 1, (Long) value);
            } else if (value instanceof Integer) {
                p.setInt(i + 1, (Integer) value);
            } else {
                p.setString(i + 1, (String) value);
            }
        }
    }

    private static Batch map(ResultSet r, boolean withPayload) throws SQLException {
        Batch b = new Batch();
        b.setQueue(r.getString("QUEUE_NAME"));
        b.setBatchId(r.getString("BATCH_ID"));
        b.setState(BatchState.valueOf(r.getString("STATE")));
        b.setContentType(r.getString("CONTENT_TYPE"));
        b.setChannelId(r.getString("CHANNEL_ID"));
        b.setMessageId(r.getLong("MESSAGE_ID"));
        b.setQueuedAt(r.getLong("QUEUED_AT"));
        b.setServedAt(r.getLong("SERVED_AT"));
        b.setAcknowledgedAt(r.getLong("ACKNOWLEDGED_AT"));
        b.setServeCount(r.getInt("SERVE_COUNT"));
        b.setReplayCount(r.getInt("REPLAY_COUNT"));
        b.setClientTransactionId(r.getString("CLIENT_TX_ID"));
        b.setCallbackState(r.getString("CALLBACK_STATE"));
        b.setCallbackAttempts(r.getInt("CALLBACK_ATTEMPTS"));
        b.setCallbackLeaseUntil(r.getLong("CALLBACK_LEASE_UNTIL"));
        b.setCallbackError(r.getString("CALLBACK_ERROR"));
        if (withPayload) {
            b.setPayload(r.getString("PAYLOAD"));
        }
        return b;
    }
}
