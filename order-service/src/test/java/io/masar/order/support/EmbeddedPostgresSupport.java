package io.masar.order.support;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Starts one real PostgreSQL server per test JVM and hands out a fresh database for each test class.
 *
 * <p>The tests exercise SQL that a substitute database cannot run: {@code FOR UPDATE SKIP LOCKED} in
 * the outbox publisher and {@code INSERT ... ON CONFLICT DO NOTHING} in the idempotent consumer.
 * Using a real server keeps the tests honest, and because the binaries are embedded they run the
 * same way on a laptop and on CI without Docker.</p>
 */
public final class EmbeddedPostgresSupport {

    private static final AtomicInteger COUNTER = new AtomicInteger();

    private static EmbeddedPostgres postgres;

    private EmbeddedPostgresSupport() {
    }

    /** Creates a database whose name is unique to the caller and returns its JDBC URL. */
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
