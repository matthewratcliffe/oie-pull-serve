/*
 * SPDX-License-Identifier: MIT
 */
package org.openintegrationengine.connectors.pullserve;

import org.openintegrationengine.connectors.pullserve.server.JdbcBatchLedger;
import org.openintegrationengine.connectors.pullserve.server.LedgerSchema;

import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

/**
 * Unit tests for the protocol and the ledger rules. A plain main() with its own asserts, so the build needs no
 * test framework download: build.sh runs it and fails on a non-zero exit. The ledger rules run against the
 * in-memory ledger always, and against the JDBC ledger too when an H2 jar is on the classpath.
 */
public final class PullServeProtocolTest {

    private static final List<String> FAILURES = new ArrayList<String>();
    private static int passed;
    private static int dbCounter;

    private PullServeProtocolTest() {
    }

    public static void main(String[] args) throws Exception {
        routesParse();
        routesRejectBadLines();
        routeMatchingAndRemainders();
        batchIdsFromPaths();
        callbackUrlAndBody();
        signAndCredentials();
        backoffAndIds();
        ddlByDatabase();
        loserOfTheRaceTakesTheNextBatch();
        ledgerSuite("in-memory", new LedgerFactory() {
            public BatchLedger create() {
                return new InMemoryLedger();
            }
        });
        boolean h2 = true;
        try {
            Class.forName("org.h2.Driver");
        } catch (ClassNotFoundException e) {
            h2 = false;
            System.out.println("    (no H2 on the classpath: JDBC ledger suite skipped)");
        }
        if (h2) {
            ledgerSuite("jdbc/h2", new LedgerFactory() {
                public BatchLedger create() {
                    final String url = "jdbc:h2:mem:pullserve" + (dbCounter++) + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1";
                    return new JdbcBatchLedger(() -> DriverManager.getConnection(url), "postgres");
                }
            });
            jdbcSharedAcrossInstances();
        }

        System.out.println(passed + " checks passed, " + FAILURES.size() + " failed");
        if (!FAILURES.isEmpty()) {
            for (String failure : FAILURES) {
                System.out.println("FAIL: " + failure);
            }
            System.exit(1);
        }
    }

    interface LedgerFactory {
        BatchLedger create();
    }

    // ---------------------------------------------------------------- protocol

    static void routesParse() {
        List<Route> routes = PullServeProtocol.parseRoutes("# ABW\n/abworder ORDERS cb/orders\n\n  abwgoodsrec/   GRN  \r\n/alt ORDERS cb/orders");
        equal(3, routes.size(), "three routes");
        equal(new Route("/abworder", "ORDERS", "cb/orders"), routes.get(0), "route with callback");
        equal(new Route("/abwgoodsrec", "GRN", ""), routes.get(1), "slash added, trailing slash dropped, no callback");
        check(!routes.get(1).hasCallback(), "no callback");
        check(PullServeProtocol.parseRoutes(null).isEmpty() && PullServeProtocol.parseRoutes("  \n#x").isEmpty(), "blank is empty");
        equal("/a/b", PullServeProtocol.normalisePath("a/b//"), "normalise");
    }

    static void routesRejectBadLines() {
        rejects("/a", "one field");
        rejects("/a q cb extra", "four fields");
        rejects("/ q", "root path");
        rejects("/a q\n/a r", "duplicate path");
        rejects("/a q cb1\n/b q cb2", "one queue, two callbacks");
        check(PullServeProtocol.parseRoutes("/a q cb\n/b q cb").size() == 2, "same callback on two paths is fine");
    }

    private static void rejects(String text, String what) {
        try {
            PullServeProtocol.parseRoutes(text);
            FAILURES.add("expected rejection: " + what);
        } catch (IllegalArgumentException e) {
            passed++;
            check(e.getMessage().startsWith("Route line"), "message names the line: " + what);
        }
    }

    static void routeMatchingAndRemainders() {
        List<Route> routes = PullServeProtocol.parseRoutes("/abw ORDERS\n/abw/goods GRN");
        equal("ORDERS", PullServeProtocol.matchRoute(routes, "/abw").getQueue(), "exact");
        equal("ORDERS", PullServeProtocol.matchRoute(routes, "/abw/123").getQueue(), "under");
        equal("GRN", PullServeProtocol.matchRoute(routes, "/abw/goods/9/ack").getQueue(), "longest wins");
        check(PullServeProtocol.matchRoute(routes, "/abwx") == null, "prefix of a segment is not a match");
        check(PullServeProtocol.matchRoute(routes, "/other") == null, "no match");
        Route r = routes.get(0);
        equal("", PullServeProtocol.remainder(r, "/abw"), "collection");
        equal("", PullServeProtocol.remainder(r, "/abw/"), "collection with slash");
        equal("/x/ack", PullServeProtocol.remainder(r, "/abw/x/ack"), "remainder");
    }

    static void batchIdsFromPaths() {
        equal("abc", PullServeProtocol.batchIdOf("/abc", false), "replay id");
        equal("a b", PullServeProtocol.batchIdOf("/a%20b", false), "decoded");
        equal("a+b", PullServeProtocol.batchIdOf("/a+b", false), "plus kept");
        check(PullServeProtocol.batchIdOf("/abc/ack", false) == null, "ack path is not a replay");
        check(PullServeProtocol.batchIdOf("/abc/nope", true) == null, "only /ack");
        equal("abc", PullServeProtocol.batchIdOf("/abc/ack", true), "ack id");
        check(PullServeProtocol.batchIdOf("", false) == null && PullServeProtocol.batchIdOf("/", false) == null, "empty id");
        check(PullServeProtocol.batchIdOf("/%zz", false) == null, "bad escape");
    }

    static void callbackUrlAndBody() {
        equal("https://lt.example/api/oie/callback/east-kent/orders",
                PullServeProtocol.callbackUrl("https://lt.example/", "east-kent/orders"), "url");
        equal("https://lt.example/api/oie/callback/a%20b", PullServeProtocol.callbackUrl("https://lt.example", " a b "), "encoded");
        Batch b = new Batch();
        b.setQueue("ORDERS");
        b.setBatchId("id\"1");
        b.setQueuedAt(1000);
        b.setServedAt(2000);
        b.setServeCount(2);
        b.setChannelId("ch");
        b.setMessageId(7);
        b.setClientTransactionId("tx\n");
        String json = PullServeProtocol.callbackBody(b, BatchState.ACKNOWLEDGED);
        check(json.startsWith("{\"source\":\"pull-serve\",\"queue\":\"ORDERS\",\"batchId\":\"id\\\"1\",\"state\":\"acknowledged\""), "head " + json);
        check(json.contains("\"queuedAt\":\"1970-01-01T00:00:01Z\"") && json.contains("\"acknowledgedAt\":null"), "times " + json);
        check(json.contains("\"clientTransactionId\":\"tx\\n\"") && json.contains("\"serveCount\":2") && json.endsWith("\"messageId\":7}"), "tail " + json);
        equal("ORDERS:id\"1:acknowledged", PullServeProtocol.callbackKey(b, BatchState.ACKNOWLEDGED), "idempotency key");
        equal(BatchState.SERVED, PullServeProtocol.confirmingState(AckMode.ON_READ), "legacy confirms on served");
        equal(BatchState.ACKNOWLEDGED, PullServeProtocol.confirmingState(AckMode.EXPLICIT), "explicit confirms on ack");
        equal(BatchState.ACKNOWLEDGED, PullServeProtocol.confirmingState(AckMode.NEXT_CALL), "next call confirms on ack");
        check(PullServeProtocol.auditBody("served", "Q", "B", "served", 1).equals(
                "{\"event\":\"served\",\"queue\":\"Q\",\"batchId\":\"B\",\"state\":\"served\",\"serveCount\":1}"), "audit body");
        equal("cb/x", PullServeProtocol.callbackIdentifierOf(PullServeProtocol.parseRoutes("/a Q cb/x\n/b Q cb/x"), "Q"), "queue callback");
        equal("", PullServeProtocol.callbackIdentifierOf(PullServeProtocol.parseRoutes("/a Q"), "Q"), "none");
    }

    static void signAndCredentials() {
        equal("sha256=f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8",
                PullServeProtocol.sign("The quick brown fox jumps over the lazy dog".getBytes(StandardCharsets.UTF_8), "key"), "known HMAC vector");
        try {
            PullServeProtocol.sign(new byte[0], "");
            FAILURES.add("blank secret must throw");
        } catch (IllegalArgumentException e) {
            passed++;
        }
        check(PullServeProtocol.apiKeyMatches("k", "k") && !PullServeProtocol.apiKeyMatches("k", "") && !PullServeProtocol.apiKeyMatches(null, "k")
                && !PullServeProtocol.apiKeyMatches("K", "k"), "api key");
        String basic = "Basic " + Base64.getEncoder().encodeToString("u:p:w".getBytes(StandardCharsets.UTF_8));
        check(PullServeProtocol.basicMatches(basic, "u", "p:w"), "basic with colon in password");
        check(PullServeProtocol.basicMatches(basic.replace("Basic", "basic"), "u", "p:w"), "scheme is case-insensitive");
        check(!PullServeProtocol.basicMatches(basic, "u", "x") && !PullServeProtocol.basicMatches(null, "u", "p")
                && !PullServeProtocol.basicMatches("Basic !!!", "u", "p") && !PullServeProtocol.basicMatches(basic, "", "p"), "basic rejections");
        equal("abc", PullServeProtocol.cleanTransactionId(" abc "), "tx id trimmed");
        check(PullServeProtocol.cleanTransactionId("  ") == null && PullServeProtocol.cleanTransactionId(null) == null
                && PullServeProtocol.cleanTransactionId("x".repeat(101)) == null, "tx id rejected");
        equal("application/xml; charset=UTF-8", PullServeProtocol.withCharset(null, "UTF-8"), "default type");
        equal("text/csv; charset=x", PullServeProtocol.withCharset("text/csv; charset=x", "UTF-8"), "kept");
    }

    static void backoffAndIds() {
        equal(5000L, PullServeProtocol.callbackBackoffMillis(0), "first");
        equal(10000L, PullServeProtocol.callbackBackoffMillis(1), "doubles");
        equal(900000L, PullServeProtocol.callbackBackoffMillis(50), "capped at 15 minutes");
        check(PullServeProtocol.callbackSucceeded(200) && PullServeProtocol.callbackSucceeded(202)
                && !PullServeProtocol.callbackSucceeded(401) && !PullServeProtocol.callbackSucceeded(503), "status");
        equal(PullServeProtocol.fallbackBatchId("c", 5, 1), PullServeProtocol.fallbackBatchId("c", 5, 1), "fallback id is stable");
        check(!PullServeProtocol.fallbackBatchId("c", 5, 1).equals(PullServeProtocol.fallbackBatchId("c", 6, 1)), "fallback id differs per message");
        check(PullServeProtocol.unresolved("") && PullServeProtocol.unresolved("${x}") && PullServeProtocol.unresolved(null)
                && !PullServeProtocol.unresolved("abc"), "unresolved templates");
    }

    static void ddlByDatabase() {
        equal("TEXT", LedgerSchema.payloadType("postgres"), "postgres");
        equal("LONGTEXT", LedgerSchema.payloadType("mysql"), "mysql");
        equal("VARCHAR(MAX)", LedgerSchema.payloadType("sqlserver"), "sqlserver");
        equal("CLOB", LedgerSchema.payloadType("derby"), "derby");
        equal("TEXT", LedgerSchema.payloadType(null), "unknown");
        List<String> ddl = LedgerSchema.create("postgres");
        check(ddl.size() == 2 && ddl.get(0).contains("PRIMARY KEY (QUEUE_NAME, BATCH_ID)") && ddl.get(1).startsWith("CREATE INDEX"), "ddl shape");
    }

    // ------------------------------------------------------------ ledger rules

    private static Batch batch(String queue, String id, long queuedAt) {
        Batch b = new Batch();
        b.setQueue(queue);
        b.setBatchId(id);
        b.setContentType("application/xml");
        b.setPayload("<Orders id=\"" + id + "\"/>");
        b.setChannelId("chan");
        b.setMessageId(1);
        b.setQueuedAt(queuedAt);
        return b;
    }

    static void ledgerSuite(String name, LedgerFactory factory) throws Exception {
        System.out.println("    ledger rules: " + name);
        String n = name + ": ";
        Route plain = new Route("/o", "Q", "");
        Route called = new Route("/o", "Q", "cb/q");

        // queueing is idempotent and FIFO
        BatchLedger l = factory.create();
        check(l.enqueue(batch("Q", "b2", 20)) && l.enqueue(batch("Q", "b1", 10)), n + "enqueue");
        check(!l.enqueue(batch("Q", "b1", 99)), n + "same id again adds nothing");
        equal("b1", l.oldestQueued("Q").getBatchId(), n + "oldest first");
        equal("<Orders id=\"b1\"/>", l.oldestQueued("Q").getPayload(), n + "payload round-trips");
        check(l.oldestQueued("Other") == null && l.find("Q", "nope") == null, n + "empty / missing");
        check(l.find("Q", "b1").getPayload() != null, n + "find has payload");

        // legacy: served on read, callback owed straight away, never served twice
        ServeEngine legacy = new ServeEngine(l, AckMode.ON_READ, 0);
        ServeResult r = legacy.serve(called, "tx-1", 1000);
        equal(ServeResult.Kind.BATCH, r.getKind(), n + "legacy serves");
        equal("b1", r.getBatch().getBatchId(), n + "legacy serves oldest");
        equal(1, r.getBatch().getServeCount(), n + "serve count");
        Batch row = l.find("Q", "b1");
        equal(BatchState.SERVED, row.getState(), n + "state served");
        equal(Batch.CALLBACK_PENDING, row.getCallbackState(), n + "callback pending on read");
        equal("tx-1", row.getClientTransactionId(), n + "client transaction id kept");
        equal("b2", legacy.serve(called, null, 1001).getBatch().getBatchId(), n + "next call gets the next batch");
        equal(ServeResult.Kind.EMPTY, legacy.serve(called, null, 1002).getKind(), n + "then empty");

        // replay by id leaves the state alone and counts
        ServeResult again = legacy.replay(called, "b1");
        equal(ServeResult.Kind.BATCH, again.getKind(), n + "replay serves");
        equal(1, l.find("Q", "b1").getReplayCount(), n + "replay counted");
        equal(BatchState.SERVED, l.find("Q", "b1").getState(), n + "replay changes no state");
        equal(ServeResult.Kind.NOT_FOUND, legacy.replay(called, "zzz").getKind(), n + "unknown replay");
        l.enqueue(batch("Q", "b3", 30));
        equal(ServeResult.Kind.NOT_FOUND, legacy.replay(called, "b3").getKind(), n + "a queued batch is not a previous batch");

        // callback lease: one winner, retries after the lease, done is final
        List<String> queues = Arrays.asList("Q");
        check(l.pendingCallbacks(queues, 5000, 10).size() == 2, n + "two callbacks due");
        check(l.pendingCallbacks(Collections.<String>emptyList(), 5000, 10).isEmpty(), n + "no queues, none due");
        check(l.leaseCallback("Q", "b1", 5000, 9000), n + "first node leases");
        check(!l.leaseCallback("Q", "b1", 5001, 9000), n + "second node cannot");
        check(l.pendingCallbacks(queues, 5001, 10).size() == 1, n + "leased one is not due");
        l.callbackFailed("Q", "b1", "refused", 7000);
        check(l.pendingCallbacks(queues, 6999, 10).size() == 1 && l.pendingCallbacks(queues, 7000, 10).size() == 2, n + "retry after backoff");
        equal("refused", l.find("Q", "b1").getCallbackError(), n + "error kept");
        equal(1, l.find("Q", "b1").getCallbackAttempts(), n + "attempts counted");
        check(l.leaseCallback("Q", "b1", 7000, 9000), n + "re-lease after backoff");
        l.callbackDone("Q", "b1");
        equal(Batch.CALLBACK_DONE, l.find("Q", "b1").getCallbackState(), n + "done");
        check(l.pendingCallbacks(queues, 99999, 10).size() == 1, n + "done is not due again");
        check(!l.leaseCallback("Q", "b1", 99999, 100000), n + "done cannot be leased");
        check(l.pendingCallbacks(queues, 99999, 1).size() == 1, n + "limit respected");

        // purge: legacy served rows go, pending callbacks stay
        equal(0, legacy.purge(queues, 1000), n + "nothing older than the cutoff");
        equal(1, legacy.purge(queues, 1500), n + "served b1 purged (callback done)");
        check(l.find("Q", "b1") == null && l.find("Q", "b2") != null, n + "b2 kept: callback still pending");

        // explicit: served is not delivered; unacked is served again after the delay; ack is idempotent
        l = factory.create();
        l.enqueue(batch("Q", "e1", 10));
        l.enqueue(batch("Q", "e2", 20));
        ServeEngine explicit = new ServeEngine(l, AckMode.EXPLICIT, 60_000);
        equal("e1", explicit.serve(called, null, 1000).getBatch().getBatchId(), n + "explicit serves e1");
        equal(Batch.CALLBACK_NONE, l.find("Q", "e1").getCallbackState(), n + "no callback on read");
        equal("e2", explicit.serve(called, null, 2000).getBatch().getBatchId(), n + "e1 not served again yet");
        equal(ServeResult.Kind.EMPTY, explicit.serve(called, null, 3000).getKind(), n + "nothing else yet");
        ServeResult redo = explicit.serve(called, null, 70_000);
        equal("e1", redo.getBatch().getBatchId(), n + "unacknowledged e1 served again after the delay");
        equal(2, redo.getBatch().getServeCount(), n + "serve count 2");
        ServeResult ack = explicit.acknowledge(called, "e1", 71_000);
        equal(ServeResult.Kind.ACKNOWLEDGED, ack.getKind(), n + "ack");
        row = l.find("Q", "e1");
        check(row.getState() == BatchState.ACKNOWLEDGED && row.getAcknowledgedAt() == 71_000, n + "acknowledged state and time");
        equal(Batch.CALLBACK_PENDING, row.getCallbackState(), n + "callback owed after ack");
        equal(ServeResult.Kind.ALREADY_ACKNOWLEDGED, explicit.acknowledge(called, "e1", 72_000).getKind(), n + "ack twice");
        equal(71_000L, l.find("Q", "e1").getAcknowledgedAt(), n + "second ack changes nothing");
        equal(ServeResult.Kind.NOT_FOUND, explicit.acknowledge(called, "nope", 1).getKind(), n + "ack unknown");
        l.enqueue(batch("Q", "e3", 40));
        equal(ServeResult.Kind.NOT_SERVED, explicit.acknowledge(called, "e3", 1).getKind(), n + "ack of a queued batch refused");
        equal(ServeResult.Kind.ACKNOWLEDGED, explicit.acknowledge(plain, "e2", 80_000).getKind(), n + "ack on a route without callback");
        equal(Batch.CALLBACK_NONE, l.find("Q", "e2").getCallbackState(), n + "no callback owed without an identifier");
        equal(1, explicit.purge(queues, 100_000), n + "explicit: e2 (no callback owed) purged, e1 kept while its callback is pending");
        check(l.find("Q", "e2") == null && l.find("Q", "e1") != null, n + "e1 survives the purge");
        l.callbackDone("Q", "e1");
        equal(1, explicit.purge(queues, 100_000), n + "explicit: e1 purged once its callback is done");
        equal("e3", explicit.serve(called, null, 200_000).getBatch().getBatchId(), n + "e3 served");
        equal(0, explicit.purge(queues, 999_999_999), n + "an unacknowledged batch is never purged");

        // next call: the next GET acknowledges the previous batch
        l = factory.create();
        l.enqueue(batch("Q", "n1", 10));
        l.enqueue(batch("Q", "n2", 20));
        ServeEngine next = new ServeEngine(l, AckMode.NEXT_CALL, 0);
        next.serve(called, null, 100);
        equal(Batch.CALLBACK_NONE, l.find("Q", "n1").getCallbackState(), n + "first call acknowledges nothing");
        ServeResult second = next.serve(called, null, 200);
        equal("n2", second.getBatch().getBatchId(), n + "second call serves n2");
        equal(1, second.getAcknowledgedPrevious(), n + "and acknowledged n1");
        equal(BatchState.ACKNOWLEDGED, l.find("Q", "n1").getState(), n + "n1 acknowledged");
        equal(Batch.CALLBACK_PENDING, l.find("Q", "n1").getCallbackState(), n + "n1 callback owed");
        ServeResult third = next.serve(called, null, 300);
        equal(ServeResult.Kind.EMPTY, third.getKind(), n + "third call: empty");
        equal(1, third.getAcknowledgedPrevious(), n + "but it acknowledged n2");
    }

    /** A second ledger over the same database sees the first's rows, and cannot serve a batch the first already did. */
    static void jdbcSharedAcrossInstances() throws Exception {
        final String url = "jdbc:h2:mem:pullserveshared;MODE=PostgreSQL;DB_CLOSE_DELAY=-1";
        BatchLedger nodeA = new JdbcBatchLedger(() -> DriverManager.getConnection(url), "postgres");
        BatchLedger nodeB = new JdbcBatchLedger(() -> DriverManager.getConnection(url), "postgres");
        nodeA.enqueue(batch("Q", "s1", 1));
        check(nodeB.find("Q", "s1") != null, "jdbc: the second node sees the first node's batch");
        Batch seenByB = nodeB.oldestQueued("Q");
        check(nodeA.markServed("Q", "s1", BatchState.QUEUED, 0, 10, null, true), "jdbc: node A serves");
        check(!nodeB.markServed("Q", "s1", seenByB.getState(), seenByB.getServeCount(), 11, null, true),
                "jdbc: node B, which read it as queued, loses the compare-and-set");
        equal(1, nodeA.find("Q", "s1").getServeCount(), "jdbc: served exactly once");
        check(nodeA.leaseCallback("Q", "s1", 20, 99) && !nodeB.leaseCallback("Q", "s1", 20, 99), "jdbc: one node holds the callback lease");
        ServeEngine engineB = new ServeEngine(nodeB, AckMode.ON_READ, 0);
        equal(ServeResult.Kind.EMPTY, engineB.serve(new Route("/o", "Q", "cb"), null, 30).getKind(), "jdbc: nothing left for node B");
    }

    // ---------------------------------------------------------------- helpers

    /** Another node takes the oldest batch between this node's read and its claim: this node moves on to the next. */
    static void loserOfTheRaceTakesTheNextBatch() throws Exception {
        InMemoryLedger l = new InMemoryLedger();
        l.enqueue(batch("Q", "r1", 1));
        l.enqueue(batch("Q", "r2", 2));
        l.loseNextServe = true;
        ServeResult r = new ServeEngine(l, AckMode.ON_READ, 0).serve(new Route("/o", "Q", ""), null, 10);
        equal("r2", r.getBatch().getBatchId(), "race: the loser serves the next batch");
        equal(1, l.find("Q", "r1").getServeCount(), "race: the winner's batch is served once, not twice");
    }

    static void equal(Object expected, Object actual, String what) {
        if (expected == null ? actual == null : expected.equals(actual)) {
            passed++;
        } else {
            FAILURES.add(what + ": expected <" + expected + "> but was <" + actual + ">");
        }
    }

    static void check(boolean condition, String what) {
        if (condition) {
            passed++;
        } else {
            FAILURES.add(what);
        }
    }
}
