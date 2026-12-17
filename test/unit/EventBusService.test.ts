import test from "node:test";
import assert from "node:assert/strict";
import { EventBusService } from "../../src/main.js";
import type { ChannelModel } from "amqplib";
import type { MessageHandler } from "../../src/main.js";

test("EventBusService", async (t) => {
    await t.test("should use default logger if not provided", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        assert.equal(
            typeof (service as unknown as Record<string, unknown>)["logger"],
            "object",
        );
    });

    await t.test("should use default retry configuration", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["MAX_RETRIES"],
            3,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["RETRY_DELAY"],
            5000,
        );
    });

    await t.test("should allow custom retry configuration via parameters", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            5,
            10000,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["MAX_RETRIES"],
            5,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["RETRY_DELAY"],
            10000,
        );
    });

    await t.test("should allow custom connection retry configuration", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            7,
            2000,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)[
                "MAX_CONNECTION_RETRIES"
            ],
            7,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)[
                "INITIAL_RECONNECT_DELAY"
            ],
            2000,
        );
    });

    await t.test("should use default prefetch of 10", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["PREFETCH"],
            10,
        );
    });

    await t.test("should allow custom prefetch via parameter", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1000,
            5,
        );
        assert.equal(
            (service as unknown as Record<string, unknown>)["PREFETCH"],
            5,
        );
    });

    await t.test("connect() should reject with null connection", async () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        await assert.rejects(
            () => service.connect(null as unknown as ChannelModel),
        );
    });

    await t.test("subscribe() should keep original handler when key already exists", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        const h1: MessageHandler = async () => {};
        const h2: MessageHandler = async () => {};
        service.subscribe("k", h1);
        service.subscribe("k", h2);
        const subs = (service as unknown as Record<string, Map<string, MessageHandler>>)["subscribers"];
        assert.equal(subs.size, 1);
        assert.strictEqual(subs.get("k"), h1);
    });

    await t.test("unsubscribe() should remove handler", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        service.subscribe("k", async () => {});
        service.unsubscribe("k");
        const subs = (service as unknown as Record<string, Map<string, MessageHandler>>)["subscribers"];
        assert.equal(subs.size, 0);
    });

    await t.test("close() should handle error when canceling consumer", async () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        const priv = service as unknown as Record<string, unknown>;
        priv["consumerTag"] = "test-tag";
        priv["channel"] = {
            cancel: () => Promise.reject(new Error("cancel failed")),
            close: () => Promise.resolve(),
        };

        await service.close();
        assert.ok(true);
    });

    await t.test("should use default heartbeat of 30 and a 60s watchdog", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        const priv = service as unknown as Record<string, unknown>;
        assert.equal(priv["HEARTBEAT"], 30);
        assert.equal(priv["CONSUMER_CHECK_INTERVAL_MS"], 60000);
    });

    await t.test("should accept custom heartbeat and watchdog interval", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1000,
            10,
            15,
            60000,
        );
        const priv = service as unknown as Record<string, unknown>;
        assert.equal(priv["HEARTBEAT"], 15);
        assert.equal(priv["CONSUMER_CHECK_INTERVAL_MS"], 60000);
    });

    await t.test("reconnectDelay() should cap the exponential backoff at 60s", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1000,
        );
        const delay = (
            service as unknown as Record<
                string,
                (attempt: number) => number
            >
        )["reconnectDelay"].bind(service);
        assert.equal(delay(1), 1000);
        assert.equal(delay(3), 4000);
        assert.equal(delay(6), 32000);
        assert.equal(delay(7), 60000);
        assert.equal(delay(50), 60000);
    });

    await t.test("reconnectDelay() should respect a custom initial delay", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            100,
        );
        const delay = (
            service as unknown as Record<
                string,
                (attempt: number) => number
            >
        )["reconnectDelay"].bind(service);
        assert.equal(delay(1), 100);
        assert.equal(delay(4), 800);
    });

    await t.test("startWatchdog() should not create a timer when disabled", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1000,
            10,
            30,
            0,
        );
        const priv = service as unknown as Record<string, unknown>;
        (priv["startWatchdog"] as () => void)();
        assert.equal(priv["watchdogTimer"], undefined);
    });

    await t.test("startWatchdog() should create an unref'd timer and stopWatchdog() should clear it", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1000,
            10,
            30,
            1000,
        );
        const priv = service as unknown as Record<string, unknown>;
        (priv["startWatchdog"] as () => void)();
        const timer = priv["watchdogTimer"] as NodeJS.Timeout;
        assert.ok(timer, "watchdog timer was not created");
        assert.equal(timer.hasRef(), false, "watchdog timer should be unref'd");
        (priv["stopWatchdog"] as () => void)();
        assert.equal(priv["watchdogTimer"], undefined);
    });

    await t.test("isHealthy() should reflect channel and connection state", () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        const priv = service as unknown as Record<string, unknown>;
        assert.equal(service.isHealthy(), false);

        priv["connection"] = { connection: { stream: { destroyed: false } } };
        priv["channel"] = { connection: { stream: { destroyed: false } } };
        assert.equal(service.isHealthy(), true);

        priv["channel"] = { connection: { stream: { destroyed: true } } };
        assert.equal(service.isHealthy(), false);
    });

    await t.test("connect() should register a single close handler on an owned connection", async (t) => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        const channel = {
            on: t.mock.fn(),
            assertExchange: t.mock.fn(async () => ({})),
            assertQueue: t.mock.fn(async () => ({})),
            bindQueue: t.mock.fn(async () => ({})),
        };
        const connection = {
            on: t.mock.fn(),
            createChannel: t.mock.fn(async () => channel),
        };

        await service.connect(
            connection as unknown as ChannelModel,
            "amqp://localhost:5672",
            true,
        );

        const closeEvents = connection.on.mock.calls.filter(
            (call) => call.arguments[0] === "close",
        );
        assert.equal(closeEvents.length, 1);
    });

    await t.test("ensureChannel() should restart the consumer when the bus consumes", async (t) => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        service.subscribe("k", async () => {});
        const priv = service as unknown as Record<string, unknown>;
        priv["consumerRequested"] = true;
        priv["consumerTag"] = "old-tag";
        priv["channel"] = { connection: { stream: { destroyed: true } } };

        const newChannel = {
            on: t.mock.fn(),
            assertExchange: t.mock.fn(async () => ({})),
            assertQueue: t.mock.fn(async () => ({})),
            bindQueue: t.mock.fn(async () => ({})),
        };
        const connection = {
            connection: { stream: { destroyed: false } },
            createChannel: t.mock.fn(async () => newChannel),
        };
        priv["connection"] = connection;
        priv["connectionProvider"] = t.mock.fn(async () => connection);

        const consume = t.mock.method(
            service as unknown as { startConsumer: () => Promise<void> },
            "startConsumer",
            async () => {},
        );

        await (priv["ensureChannel"] as () => Promise<void>)();

        assert.equal(consume.mock.callCount(), 1);
    });

    await t.test("ensureChannel() should not start the consumer when it was never consuming", async (t) => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
        );
        service.subscribe("k", async () => {});
        const priv = service as unknown as Record<string, unknown>;
        priv["channel"] = { connection: { stream: { destroyed: true } } };

        const newChannel = {
            on: t.mock.fn(),
            assertExchange: t.mock.fn(async () => ({})),
            assertQueue: t.mock.fn(async () => ({})),
            bindQueue: t.mock.fn(async () => ({})),
        };
        const connection = {
            connection: { stream: { destroyed: false } },
            createChannel: t.mock.fn(async () => newChannel),
        };
        priv["connection"] = connection;
        priv["connectionProvider"] = t.mock.fn(async () => connection);

        const consume = t.mock.method(
            service as unknown as { startConsumer: () => Promise<void> },
            "startConsumer",
            async () => {},
        );

        await (priv["ensureChannel"] as () => Promise<void>)();

        assert.equal(consume.mock.callCount(), 0);
    });

    await t.test("should stop channel reconnection when there is no recovery path", async () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1,
        );
        const priv = service as unknown as Record<string, unknown>;
        // No provider, no URL and a dead connection: nothing can recover it
        priv["connection"] = { connection: { stream: { destroyed: true } } };

        await (priv["handleChannelReconnect"] as () => Promise<void>)();

        assert.equal(priv["isReconnecting"], false);
    });

    await t.test("should keep retrying channel reconnection beyond the legacy retry budget", { timeout: 10000 }, async () => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            2,
            10,
        );
        const priv = service as unknown as Record<string, unknown>;

        const newChannel = {
            on: t.mock.fn(),
            assertExchange: t.mock.fn(async () => ({})),
            assertQueue: t.mock.fn(async () => ({})),
            bindQueue: t.mock.fn(async () => ({})),
        };
        const fakeConn = {
            connection: { stream: { destroyed: false } },
            createChannel: t.mock.fn(async () => newChannel),
        };
        let calls = 0;
        const provider = t.mock.fn(async () => {
            calls++;
            if (calls <= 5) throw new Error("broker down");
            return fakeConn;
        });
        priv["connectionProvider"] = provider;

        // The loop terminates by itself once the provider succeeds
        await (priv["handleChannelReconnect"] as () => Promise<void>)();

        assert.ok(
            provider.mock.callCount() > 2,
            `should retry beyond the legacy budget of 2, got ${provider.mock.callCount()} attempts`,
        );
        assert.equal(priv["isReconnecting"], false);
    });

    await t.test("should stop an in-progress reconnection loop when close() is called", { timeout: 10000 }, async (t) => {
        const service = new EventBusService(
            "test-exchange",
            "test-queue",
            "test-source",
            "1.0.0",
            undefined,
            3,
            5000,
            10,
            1,
        );
        const priv = service as unknown as Record<string, unknown>;
        service.subscribe("k", async () => {});
        const provider = t.mock.fn(async () => {
            throw new Error("broker down");
        });
        priv["connectionProvider"] = provider;

        const pending = (priv["handleChannelReconnect"] as () => Promise<void>)();

        // Wait until at least one attempt happened (real timers)
        const deadline = Date.now() + 2000;
        while (Date.now() < deadline && provider.mock.callCount() < 1) {
            await new Promise((resolve) => setTimeout(resolve, 5));
        }
        assert.ok(
            provider.mock.callCount() >= 1,
            `provider was called ${provider.mock.callCount()} times`,
        );

        // Closing the bus must abort the pending reconnection loop
        await service.close();
        const callsAfterClose = provider.mock.callCount();
        await pending;

        assert.equal(provider.mock.callCount(), callsAfterClose);
        assert.equal(priv["isReconnecting"], false);
    });
});
