/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** The ledger states of a batch: Queued, then Served, then Acknowledged. */
public enum BatchState {
    QUEUED, SERVED, ACKNOWLEDGED;

    /** The lower-case name used in the callback body and the state header. */
    public String wire() {
        return name().toLowerCase(java.util.Locale.ROOT);
    }
}
