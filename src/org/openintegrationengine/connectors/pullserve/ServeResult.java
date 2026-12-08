/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** What the ledger logic decided for one request. */
public final class ServeResult {

    /** The outcome kinds. */
    public enum Kind {
        /** A batch to send back. */
        BATCH,
        /** Nothing queued. */
        EMPTY,
        /** No such batch (or, for a replay, it has not been served yet). */
        NOT_FOUND,
        /** The acknowledgement was applied. */
        ACKNOWLEDGED,
        /** The batch was already acknowledged; nothing changed. */
        ALREADY_ACKNOWLEDGED,
        /** The batch has not been served, so it cannot be acknowledged. */
        NOT_SERVED
    }

    private final Kind kind;
    private final Batch batch;
    private final boolean replay;
    private final int acknowledgedPrevious;

    ServeResult(Kind kind, Batch batch, boolean replay, int acknowledgedPrevious) {
        this.kind = kind;
        this.batch = batch;
        this.replay = replay;
        this.acknowledgedPrevious = acknowledgedPrevious;
    }

    public Kind getKind() { return kind; }
    public Batch getBatch() { return batch; }
    public boolean isReplay() { return replay; }
    /** How many earlier batches the next-call mode acknowledged on the way. */
    public int getAcknowledgedPrevious() { return acknowledgedPrevious; }
}
