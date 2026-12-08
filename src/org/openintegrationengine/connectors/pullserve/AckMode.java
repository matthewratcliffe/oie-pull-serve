/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** When a served batch counts as delivered. Serialised by name. */
public enum AckMode {

    /** Legacy behaviour: the batch is delivered the moment it is read. link-trak is called back at once. */
    ON_READ("Mark served when read (legacy)"),

    /**
     * The caller confirms with {@code POST {path}/{batchId}/ack}. An unconfirmed batch is served again,
     * with the same id, once the redelivery delay has passed.
     */
    EXPLICIT("Explicit acknowledgement (POST)"),

    /** The caller's next collection request confirms the previous batch, then gets the next one. */
    NEXT_CALL("Acknowledge on the next call");

    private final String label;

    private AckMode(String label) {
        this.label = label;
    }

    @Override
    public String toString() {
        return label;
    }
}
