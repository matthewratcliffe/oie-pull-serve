/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import java.util.Objects;

/** One endpoint of the listener: a path, the queue it serves, and the link-trak callback identifier (may be blank). */
public final class Route {

    private final String path;
    private final String queue;
    private final String callbackIdentifier;

    public Route(String path, String queue, String callbackIdentifier) {
        this.path = path;
        this.queue = queue;
        this.callbackIdentifier = callbackIdentifier == null ? "" : callbackIdentifier;
    }

    public String getPath() { return path; }
    public String getQueue() { return queue; }
    public String getCallbackIdentifier() { return callbackIdentifier; }

    public boolean hasCallback() {
        return !callbackIdentifier.isEmpty();
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof Route)) {
            return false;
        }
        Route o = (Route) obj;
        return path.equals(o.path) && queue.equals(o.queue) && callbackIdentifier.equals(o.callbackIdentifier);
    }

    @Override
    public int hashCode() {
        return Objects.hash(path, queue, callbackIdentifier);
    }

    @Override
    public String toString() {
        return path + " -> " + queue + (hasCallback() ? " (callback " + callbackIdentifier + ")" : "");
    }
}
