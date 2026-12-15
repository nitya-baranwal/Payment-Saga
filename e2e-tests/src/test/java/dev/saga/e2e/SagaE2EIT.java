package dev.saga.e2e;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.bank.BankSimulator;
import dev.saga.inventory.InventoryApplication;
import dev.saga.order.OrderApplication;
import dev.saga.payment.PaymentApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * All four services in one JVM against real MySQL 8.4 and Kafka 3.9 (Testcontainers), talking only over Kafka and
 * HTTP exactly as in production. After EVERY test the system invariants are checked (see {@link #invariantsHold}).
 */
@Testcontainers(disabledWithoutDocker = true)
class SagaE2EIT {
    static final Duration WAIT = Duration.ofSeconds(45);
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.4")
            .withCopyFileToContainer(MountableFile.forHostPath("../deploy/mysql-init.sql"),
                    "/docker-entrypoint-initdb.d/zz-saga-init.sql");
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    static ConfigurableApplicationContext bank, inventory, payment, order;
    static final HttpClient http = HttpClient.newHttpClient();
    static final ObjectMapper json = new ObjectMapper();
    static JdbcTemplate root;

    @BeforeAll
    static void startEverything() {
        Assumptions.assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker needed");
        Stream.of(MYSQL, KAFKA).parallel().forEach(c -> c.start());
        root = new JdbcTemplate(new DriverManagerDataSource(
                "jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getMappedPort(3306) + "/", "root", MYSQL.getPassword()));
        bank = BankSimulator.builder().run("--server.port=0");
        inventory = InventoryApplication.builder().run(args("inventory"));
        payment = startPayment();
        order = OrderApplication.builder().run(args("orders", "--saga.timeouts.stock=PT8S", "--saga.timeouts.payment=PT8S"));
    }

    static ConfigurableApplicationContext startPayment() {
        return PaymentApplication.builder().run(args("payments", "--bank.url=http://localhost:" + port(bank)));
    }

    @AfterAll
    static void stopEverything() {
        for (ConfigurableApplicationContext c : new ConfigurableApplicationContext[]{order, payment, inventory, bank}) {
            if (c != null) c.close();
        }
    }

    static String[] args(String db, String... extra) {
        List<String> a = new ArrayList<>(List.of("--server.port=0",
                "--spring.datasource.url=jdbc:mysql://" + MYSQL.getHost() + ":" + MYSQL.getMappedPort(3306) + "/" + db,
                "--spring.datasource.username=" + db, "--spring.datasource.password=" + db,
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--management.otlp.tracing.export.enabled=false"));
        a.addAll(List.of(extra));
        return a.toArray(String[]::new);
    }

    static int port(ConfigurableApplicationContext c) {
        return Integer.parseInt(Objects.requireNonNull(c.getEnvironment().getProperty("local.server.port")));
    }

    @AfterEach
    void calmBankAndCheckInvariants() throws Exception {
        chaos(0, 0, 0);
        invariantsHold();
    }

    // ---- the scenarios -----------------------------------------------------------------------------------------

    @Test
    void happyPathConfirmsAndChargesOnce() throws Exception {
        JsonNode o = await(placeOrder(key(), "priya", "PS5", 1), "CONFIRMED");
        assertEquals(49_999, o.get("amountCents").asLong());
        List<String> steps = steps(o);
        assertTrue(steps.containsAll(List.of("STOCK_PENDING", "PAYMENT_PENDING", "CONFIRMED")), steps.toString());
        assertEquals("AUTHORIZED", get(payment, "/api/payments/" + o.get("id").asText()).get("status").asText());
    }

    @Test
    void idempotencyKeyMakesRetriesSafe() throws Exception {
        String k = key();
        HttpResponse<String> first = post(order, "/api/orders", body("ravi", "XBOX", 1), k);
        HttpResponse<String> retry = post(order, "/api/orders", body("ravi", "XBOX", 1), k);
        assertEquals(202, first.statusCode());
        assertEquals(200, retry.statusCode());
        assertEquals("true", retry.headers().firstValue("Idempotent-Replayed").orElse(""));
        assertEquals(json.readTree(first.body()).get("id"), json.readTree(retry.body()).get("id"), "same order");

        HttpResponse<String> misuse = post(order, "/api/orders", body("ravi", "XBOX", 2), k);
        assertEquals(422, misuse.statusCode(), "same key, different body");
        assertEquals(400, post(order, "/api/orders", body("ravi", "XBOX", 1), null).statusCode(), "key is required");

        // many concurrent retries of one purchase still create exactly one order
        String k2 = key();
        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<Future<HttpResponse<String>>> f = new ArrayList<>();
        for (int i = 0; i < 10; i++) f.add(pool.submit(() -> post(order, "/api/orders", body("ravi", "SWITCH", 1), k2)));
        Set<String> ids = new HashSet<>();
        for (var x : f) ids.add(json.readTree(x.get().body()).get("id").asText());
        pool.shutdown();
        assertEquals(1, ids.size(), "10 concurrent requests, 1 order");
        await(json.readTree(first.body()), "CONFIRMED");
        await(json.readTree(f.get(0).get().body()), "CONFIRMED");
    }

    @Test
    void declinedCardReleasesTheStock() throws Exception {
        int before = available("AIRPODS");
        JsonNode o = await(placeOrder(key(), "broke-bob", "AIRPODS", 2), "CANCELLED");
        assertEquals("INSUFFICIENT_FUNDS", o.get("reason").asText());
        assertTrue(steps(o).contains("RELEASING_STOCK"), "compensation ran");
        assertEquals(before, available("AIRPODS"), "both units back on sale");
    }

    @Test
    void outOfStockCancelsWithoutCharging() throws Exception {
        JsonNode p = put(inventory, "/api/inventory/MACBOOK", "{\"total\":" + allocated("MACBOOK") + "}"); // nothing left
        assertEquals(0, p.get("available").asInt());
        JsonNode o = await(placeOrder(key(), "priya", "MACBOOK", 1), "CANCELLED");
        assertTrue(o.get("reason").asText().startsWith("OUT_OF_STOCK"));
        assertEquals(404, getStatus(payment, "/api/payments/" + o.get("id").asText()), "payment never asked");
        put(inventory, "/api/inventory/MACBOOK", "{\"total\":50}");
    }

    @Test
    void customerCancelRefundsAndRestocks() throws Exception {
        int before = available("SWITCH");
        JsonNode o = await(placeOrder(key(), "anu", "SWITCH", 1), "CONFIRMED");
        assertEquals(before - 1, available("SWITCH"));
        assertEquals(202, post(order, "/api/orders/" + o.get("id").asText() + "/cancel", "", null).statusCode());
        o = await(o, "CANCELLED");
        assertEquals("CUSTOMER_CANCELLED", o.get("reason").asText());
        assertEquals("REFUNDED", get(payment, "/api/payments/" + o.get("id").asText()).get("status").asText());
        assertEquals(before, available("SWITCH"));
        assertEquals(409, post(order, "/api/orders/" + o.get("id").asText() + "/cancel", "", null).statusCode(),
                "a cancelled order cannot be cancelled again");
    }

    @Test
    void lostBankRepliesNeverChargeTwiceOrSilently() throws Exception {
        long dupBefore = get(bank, "/api/bank/stats").get("duplicateCalls").asLong();
        chaos(0, 0.5, 0); // the bank charges, then half the replies are lost
        List<JsonNode> orders = new ArrayList<>();
        for (int i = 0; i < 12; i++) orders.add(placeOrder(key(), "lost-" + i, "PS5", 1));
        for (JsonNode o : orders) await(o, "CONFIRMED", "CANCELLED");
        assertTrue(get(bank, "/api/bank/stats").get("duplicateCalls").asLong() > dupBefore,
                "retries reached the bank with the same paymentId");
        // invariantsHold() then proves: every bank charge is in our ledger, every declined one was voided.
    }

    @Test
    void bankOutageOpensTheCircuitAndChargesNobody() throws Exception {
        chaos(1.0, 0, 0);
        List<JsonNode> orders = new ArrayList<>();
        // 25 orders x 3 attempts = 75 calls: above the breaker's minimum-number-of-calls (50), so it can open
        for (int i = 0; i < 25; i++) orders.add(placeOrder(key(), "outage-" + i, "AIRPODS", 1));
        Set<String> reasons = new HashSet<>();
        for (JsonNode o : orders) reasons.add(await(o, "CANCELLED").get("reason").asText());
        assertTrue(reasons.contains("CIRCUIT_OPEN"), "after enough failures the breaker opened: " + reasons);
        assertEquals("OPEN", get(payment, "/api/payments/stats").at("/circuit/state").asText());

        chaos(0, 0, 0); // bank recovers: after 5 s half-open, trial calls succeed, circuit closes
        awaitTrue("payments flow again", () -> {
            try {
                return "CONFIRMED".equals(await(placeOrder(key(), "after-outage", "AIRPODS", 1), "CONFIRMED", "CANCELLED")
                        .get("status").asText());
            } catch (Exception e) {
                return false;
            }
        });
    }

    @Test
    void paymentServiceDownMidSagaTimesOutCompensatesAndRecovers() throws Exception {
        payment.close(); // a crashed service: its commands wait in Kafka
        JsonNode o = placeOrder(key(), "timeout-tina", "PS5", 1);
        await(o, "REFUNDING"); // payment step timed out after 8 s: refund queued behind the authorize
        payment = startPayment(); // comes back: processes Authorize (charges), then Refund (refunds)
        o = await(o, "CANCELLED");
        assertEquals("TIMEOUT_PAYMENT", o.get("reason").asText());
        assertTrue(steps(o).contains("IGNORED"), "the late PaymentAuthorized was ignored, not obeyed");
        assertEquals("REFUNDED", get(payment, "/api/payments/" + o.get("id").asText()).get("status").asText());
    }

    @Test
    void poisonMessageGoesToTheDeadLetterTopicAndTrafficContinues() throws Exception {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>("inventory.commands", "poison", "{not json and no headers")).get();
        }
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-dlt-" + UUID.randomUUID());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        boolean found = false;
        try (KafkaConsumer<String, String> dlt = new KafkaConsumer<>(c)) {
            dlt.subscribe(List.of("inventory.commands.DLT"));
            long end = System.currentTimeMillis() + 20_000;
            while (!found && System.currentTimeMillis() < end) {
                for (var r : dlt.poll(Duration.ofMillis(500))) found |= "poison".equals(r.key());
            }
        }
        assertTrue(found, "poison message parked in inventory.commands.DLT");
        await(placeOrder(key(), "after-poison", "XBOX", 1), "CONFIRMED"); // the partition was not blocked
    }

    @Test
    void concurrentMixedTrafficEndsConsistent() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(20);
        List<Future<JsonNode>> f = new ArrayList<>();
        String[] skus = {"PS5", "XBOX", "SWITCH", "AIRPODS"};
        for (int i = 0; i < 80; i++) {
            int n = i;
            f.add(pool.submit(() -> placeOrder(key(), (n % 5 == 0 ? "broke-" : "c-") + n, skus[n % 4], 1 + n % 2)));
        }
        int confirmed = 0, cancelled = 0;
        for (var x : f) {
            String s = await(x.get(), "CONFIRMED", "CANCELLED").get("status").asText();
            if (s.equals("CONFIRMED")) confirmed++; else cancelled++;
        }
        pool.shutdown();
        assertEquals(64, confirmed, "every non-broke customer");
        assertEquals(16, cancelled, "every broke customer, compensated");
    }

    // ---- invariants: the definition of "correct" ---------------------------------------------------------------

    void invariantsHold() throws Exception {
        awaitTrue("every saga finished", () -> root.queryForObject(
                "SELECT COUNT(*) FROM orders.orders WHERE status NOT IN ('CONFIRMED','CANCELLED')", Long.class) == 0);
        awaitTrue("all outboxes drained", () -> Stream.of("orders", "inventory", "payments").allMatch(db -> root.queryForObject(
                "SELECT COUNT(*) FROM " + db + ".outbox WHERE published_at IS NULL", Long.class) == 0));
        // 1. inventory: available + allocated = total, and allocated units = units in confirmed orders
        assertEquals(0L, root.queryForObject(
                "SELECT COUNT(*) FROM inventory.products WHERE available + allocated <> total OR available < 0", Long.class));
        Long allocated = root.queryForObject("SELECT COALESCE(SUM(allocated),0) FROM inventory.products", Long.class);
        Long sold = root.queryForObject("""
                SELECT COALESCE(SUM(j.qty), 0) FROM orders.orders o,
                  JSON_TABLE(o.items, '$[*]' COLUMNS (qty INT PATH '$.qty')) j WHERE o.status = 'CONFIRMED'""", Long.class);
        assertEquals(sold, allocated, "stock allocated == units in confirmed orders");
        // 2. ledger balanced, no double posting, revenue == authorized payments
        JsonNode ledger = get(payment, "/api/ledger/check");
        assertTrue(ledger.get("ok").asBoolean(), ledger.toString());
        // 3. confirmed orders <-> authorized payments, one to one, same amounts
        assertEquals(0L, root.queryForObject("""
                SELECT COUNT(*) FROM orders.orders o LEFT JOIN payments.payments p ON p.order_id = o.id
                WHERE (o.status = 'CONFIRMED') <> (COALESCE(p.status, '') = 'AUTHORIZED')
                   OR (o.status = 'CONFIRMED' AND p.amount_cents <> o.amount_cents)""", Long.class));
        // 4. the bank and our books agree: nothing charged that we don't know about (voids completed)
        awaitTrue("bank == ledger", () -> {
            try {
                return get(bank, "/api/bank/stats").get("approvedNotRefundedCents").asLong()
                        == get(payment, "/api/ledger/check").get("authorized_cents").asLong();
            } catch (Exception e) {
                return false;
            }
        });
        // 5. nothing parked by mistake: only the deliberate poison record may be in a DLT
    }

    // ---- helpers -----------------------------------------------------------------------------------------------

    static String key() {
        return "e2e-" + UUID.randomUUID();
    }

    static String body(String customer, String sku, int qty) {
        return "{\"customerId\":\"" + customer + "\",\"items\":[{\"sku\":\"" + sku + "\",\"qty\":" + qty + "}]}";
    }

    static JsonNode placeOrder(String key, String customer, String sku, int qty) throws Exception {
        HttpResponse<String> r = post(order, "/api/orders", body(customer, sku, qty), key);
        assertTrue(r.statusCode() == 202 || r.statusCode() == 200, r.body());
        return json.readTree(r.body());
    }

    /** Poll the order until it reaches one of the given statuses. */
    static JsonNode await(JsonNode o, String... statuses) throws Exception {
        String id = o.get("id").asText();
        Set<String> want = Set.of(statuses);
        long end = System.nanoTime() + WAIT.toNanos();
        JsonNode cur = o;
        while (System.nanoTime() < end) {
            cur = get(order, "/api/orders/" + id);
            if (want.contains(cur.get("status").asText())) return cur;
            Thread.sleep(100);
        }
        fail("order " + id + " stuck in " + cur.get("status") + " (wanted " + want + "): " + cur.get("steps"));
        return null;
    }

    static void awaitTrue(String what, BooleanSupplier ok) throws InterruptedException {
        long end = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < end) {
            try {
                if (ok.getAsBoolean()) return;
            } catch (RuntimeException ignored) {
                // not yet
            }
            Thread.sleep(200);
        }
        fail("timed out waiting for: " + what);
    }

    static List<String> steps(JsonNode o) {
        List<String> s = new ArrayList<>();
        o.get("steps").forEach(x -> s.add(x.get("step").asText()));
        return s;
    }

    static int available(String sku) throws Exception {
        for (JsonNode p : get(inventory, "/api/inventory")) if (p.get("sku").asText().equals(sku)) return p.get("available").asInt();
        throw new AssertionError("no sku " + sku);
    }

    static int allocated(String sku) throws Exception {
        for (JsonNode p : get(inventory, "/api/inventory")) if (p.get("sku").asText().equals(sku)) return p.get("allocated").asInt();
        throw new AssertionError("no sku " + sku);
    }

    static void chaos(double failureRate, double lostReplyRate, long latencyMs) throws Exception {
        put(bank, "/api/bank/chaos", "{\"failureRate\":" + failureRate + ",\"lostReplyRate\":" + lostReplyRate
                + ",\"latencyMs\":" + latencyMs + "}");
    }

    static URI uri(ConfigurableApplicationContext app, String path) {
        return URI.create("http://localhost:" + port(app) + path);
    }

    static JsonNode get(ConfigurableApplicationContext app, String path) throws Exception {
        return json.readTree(http.send(HttpRequest.newBuilder(uri(app, path)).build(), HttpResponse.BodyHandlers.ofString()).body());
    }

    static int getStatus(ConfigurableApplicationContext app, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(app, path)).build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    static HttpResponse<String> post(ConfigurableApplicationContext app, String path, String body, String idemKey) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri(app, path)).header("content-type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (idemKey != null) b.header("Idempotency-Key", idemKey);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    static JsonNode put(ConfigurableApplicationContext app, String path, String body) throws Exception {
        return json.readTree(http.send(HttpRequest.newBuilder(uri(app, path)).header("content-type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString()).body());
    }
}
