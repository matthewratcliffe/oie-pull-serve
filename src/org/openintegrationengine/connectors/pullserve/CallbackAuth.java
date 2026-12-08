/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

/** How the listener authenticates its callback to link-trak; the same modes as the Link-trak Sender. */
public enum CallbackAuth {

    NONE("None"),
    API_KEY("API key"),
    HMAC("HMAC signature"),
    MTLS("mTLS client certificate"),
    OAUTH2_BEARER("OAuth2 bearer token");

    private final String label;

    private CallbackAuth(String label) {
        this.label = label;
    }

    @Override
    public String toString() {
        return label;
    }
}
