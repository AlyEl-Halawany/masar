package io.masar.fulfilment.support;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Starts one real PostgreSQL server per test JVM and hands out a fresh database for each test class.
 *
 * <p>The consumer's guarantees rest on PostgreSQL specifics, {@code ON CONFLICT DO NOTHING} for the
 * idempotency claim and a guarded {@code UPDATE} for stock, so the tests run against a real server
 * rather than a substitute.</p>
 */
public final class EmbeddedPostgresSupport {

    private static final AtomicInteger COUNTER = new AtomicInteger();

    private static EmbeddedPostgres postgres;

    private EmbeddedPostgresSupport() {
    }

    public static synchronized String freshDatabaseUrl(String prefix) {
        EmbeddedPostgres server = server();
        String database = prefix + "_" + COUNTER.incrementAndGet();
        try (Connection connection = server.getPostgresDatabase().getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        } catch (SQLException e) {
            throw new IllegalStateException("could not create test database " + database, e);
        }
        return server.getJdbcUrl("postgres", database);
    }

    private static EmbeddedPostgres server() {
        if (postgres == null) {
            try {
                postgres = EmbeddedPostgres.builder().start();
            } catch (IOException e) {
                throw new IllegalStateException("could not start embedded PostgreSQL", e);
            }
            EmbeddedPostgres started = postgres;
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    started.close();
                } catch (IOException ignored) {
                    // the JVM is going away anyway
                }
            }));
        }
        return postgres;
    }
}
