/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve.server;

import java.sql.Connection;
import java.sql.SQLException;

/** Where the ledger gets a connection: the engine's pool in production, anything in a test. Callers close what they get. */
public interface ConnectionSource {

    Connection open() throws SQLException;
}
