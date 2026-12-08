/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** What the Pull-serve Listener expects from the caller. Serialised by name. TLS is the proxy's job. */
public enum ListenerAuth {

    NONE("None"),

    /** The {@code X-Api-Key} header must equal the configured key. */
    API_KEY("API key"),

    /** {@code Authorization: Basic}. */
    BASIC("Basic (user name and password)");

    private final String label;

    private ListenerAuth(String label) {
        this.label = label;
    }

    @Override
    public String toString() {
        return label;
    }
}
