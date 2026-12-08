/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import com.mirth.connect.donkey.server.DonkeyConnectionPools;
import com.mirth.connect.donkey.server.data.jdbc.ConnectionPool;
import com.mirth.connect.server.controllers.ControllerFactory;

import javax.sql.DataSource;

/**
 * The one ledger of this engine node, over the engine's own connection pool (the database that holds the
 * message store and, in a multi-node stack, is shared by every node).
 */
final class LedgerProvider {

    private static JdbcBatchLedger instance;

    private LedgerProvider() {
    }

    static synchronized JdbcBatchLedger get() {
        if (instance == null) {
            String databaseType = ControllerFactory.getFactory().createConfigurationController().getDatabaseType();
            ConnectionPool pool = DonkeyConnectionPools.getInstance().getConnectionPool();
            instance = new JdbcBatchLedger(() -> {
                DataSource dataSource = pool.getDataSource();
                java.sql.Connection connection = dataSource != null ? dataSource.getConnection()
                        : pool.getConnection().getConnection();
                // Each ledger statement is its own transaction: the compare-and-set is the whole point.
                connection.setAutoCommit(true);
                return connection;
            }, databaseType);
        }
        return instance;
    }
}
