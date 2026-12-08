/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** The ledger table, as DDL for the engine's database type. */
public final class LedgerSchema {

    public static final String TABLE = "PULLSERVE_BATCH";

    private LedgerSchema() {
    }

    /** The column type for the payload, which can be large. Unknown types get TEXT. */
    public static String payloadType(String databaseType) {
        String type = databaseType == null ? "" : databaseType.toLowerCase(Locale.ROOT);
        if (type.contains("mysql")) {
            return "LONGTEXT";
        }
        if (type.contains("sqlserver")) {
            return "VARCHAR(MAX)";
        }
        if (type.contains("oracle") || type.contains("derby")) {
            return "CLOB";
        }
        return "TEXT";
    }

    /** The statements that create the table and its index. */
    public static List<String> create(String databaseType) {
        List<String> statements = new ArrayList<String>();
        statements.add("CREATE TABLE " + TABLE + " ("
                + "QUEUE_NAME VARCHAR(100) NOT NULL, "
                + "BATCH_ID VARCHAR(100) NOT NULL, "
                + "STATE VARCHAR(20) NOT NULL, "
                + "CONTENT_TYPE VARCHAR(200), "
                + "PAYLOAD " + payloadType(databaseType) + ", "
                + "CHANNEL_ID VARCHAR(40), "
                + "MESSAGE_ID BIGINT, "
                + "QUEUED_AT BIGINT NOT NULL, "
                + "SERVED_AT BIGINT NOT NULL, "
                + "ACKNOWLEDGED_AT BIGINT NOT NULL, "
                + "SERVE_COUNT INTEGER NOT NULL, "
                + "REPLAY_COUNT INTEGER NOT NULL, "
                + "CLIENT_TX_ID VARCHAR(100), "
                + "CALLBACK_STATE VARCHAR(10) NOT NULL, "
                + "CALLBACK_ATTEMPTS INTEGER NOT NULL, "
                + "CALLBACK_LEASE_UNTIL BIGINT NOT NULL, "
                + "CALLBACK_ERROR VARCHAR(500), "
                + "PRIMARY KEY (QUEUE_NAME, BATCH_ID))");
        statements.add("CREATE INDEX PULLSERVE_BATCH_IX1 ON " + TABLE + " (QUEUE_NAME, STATE, QUEUED_AT)");
        return statements;
    }
}
