import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { ChannelModel, Message } from "amqplib";
import type { Logger } from "pino";
import { EventBusService } from "../../src/main.js";

type Delivery = (msg: Message | null) => void | Promise<void>;
type Stream = { destroyed: boolean };

/**
 * In-memory stand-in for an amqplib channel. Like the broker, it closes
 * itself (406 PRECONDITION_FAILED) when asked to ack a delivery tag it never
 * delivered, and every send on a closed channel throws.
 */
class FakeChannel extends EventEmitter {
    readonly connection: { stream: Stream };
    closed = false;
    readonly consumers: Delivery[] = [];
    readonly delivered = new Set<Message>();
    readonly acks: Message[] = [];
    readonly nacks: Message[] = [];
    readonly published: unknown[] = [];
    checkQueueImpl?: () => Promise<{ consumerCount: number }>;

    constructor(
        connection: { stream: Stream },
        private readonly queue: { missingFor: number } = { missingFor: 0 },
    ) {
        super();
        this.connection = connection;
    }

    async assertExchange() { this.assertOpen(); return {}; }
    async assertQueue() { this.assertOpen(); return {}; }
    async bindQueue() { this.assertOpen(); return {}; }
    async prefetch() { this.assertOpen(); return {}; }
    async cancel() { return {}; }

    async consume(_queue: string, onMessage: Delivery) {
        this.assertOpen();
        if (this.queue.missingFor > 0) {
            // Like the broker: 404 on a missing queue closes the channel
            this.queue.missingFor--;
            this.emit("error", new Error("NOT_FOUND - queue process is stopped by supervisor"));
            this.kill();
            throw new Error("NOT_FOUND - queue process is stopped by supervisor");
        }
        this.consumers.push(onMessage);
        return { consumerTag: `ctag-${this.consumers.length}` };
    }

    async checkQueue() {
        if (this.checkQueueImpl) return this.checkQueueImpl();
        this.assertOpen();
        return { consumerCount: this.consumers.length };
    }

    ack(msg: Message) { this.settle(msg); this.acks.push(msg); }
    nack(msg: Message) { this.settle(msg); this.nacks.push(msg); }

    publish(...args: unknown[]) {
        this.assertOpen();
        this.published.push(args);
        return true;
    }

    async close() { this.kill(); }

    kill() {
        if (this.closed) return;
        this.closed = true;
        this.emit("close");
    }

    /** Delivers a message to the last registered consumer. */
    deliver(content: string): Promise<void> {
        const msg = {
            content: Buffer.from(content),
            fields: { deliveryTag: this.delivered.size + 1 },
            properties: { headers: {}, contentType: "application/json" },
        } as unknown as Message;
        this.delivered.add(msg);
        const onMessage = this.consumers[this.consumers.length - 1];
        assert.ok(onMessage, "no consumer registered on this channel");
        return Promise.resolve(onMessage(msg));
    }

    private settle(msg: Message) {
        this.assertOpen();
        if (!this.delivered.has(msg)) {
            this.emit("error", new Error("PRECONDITION_FAILED - unknown delivery tag"));
            this.kill();
        }
    }

    private assertOpen() {
        if (this.closed) throw new Error("Channel closed");
    }
}

class FakeConnection extends EventEmitter {
    readonly connection = { stream: { destroyed: false } };
    readonly channels: FakeChannel[] = [];
    /** Number of upcoming consume() calls that find the queue missing. */
    readonly queue = { missingFor: 0 };

    async createChannel() {
        if (this.connection.stream.destroyed) throw new Error("Connection closed");
        const channel = new FakeChannel(this.connection, this.queue);
        this.channels.push(channel);
        return channel;
    }

    /** Simulates the broker dropping the connection. */
    kill() {
        this.connection.stream.destroyed = true;
        for (const channel of this.channels) channel.kill();
        this.emit("close");
    }
}

function liveConsumers(...connections: FakeConnection[]): number {
    return connections
        .flatMap((conn) => conn.channels)
        .filter((channel) => !channel.closed)
        .reduce((sum, channel) => sum + channel.consumers.length, 0);
}

async function until(condition: () => boolean, timeoutMs = 3000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!condition()) {
        if (Date.now() > deadline) throw new Error("condition not met in time");
        await new Promise((resolve) => setTimeout(resolve, 5));
    }
}

function gate() {
    let open!: () => void;
    const opened = new Promise<void>((resolve) => { open = resolve; });
    return { opened, open };
}

function recordingLogger() {
    const entries: { level: string; msg: string }[] = [];
    const record = (level: string) => (...args: unknown[]) => {
        const msg = args.find((arg) => typeof arg === "string") as string | undefined;
        entries.push({ level, msg: msg ?? "" });
    };
    const logger = {
        trace: record("trace"),
        debug: record("debug"),
        info: record("info"),
        warn: record("warn"),
        error: record("error"),
        fatal: record("fatal"),
    };
    return { logger: logger as unknown as Logger, entries };
}

function newBus(reconnectDelay = 20, logger?: Logger) {
    return new EventBusService(
        "recovery-exchange",
        "recovery-queue",
        "test",
        "1.0.0",
        logger,
        3,
        5000,
        10,
        reconnectDelay,
    );
}

function priv(bus: EventBusService) {
    return bus as unknown as Record<string, unknown>;
}

function connectionModel(conn: FakeConnection) {
    return conn as unknown as ChannelModel;
}

const event = {
    type: "test.event",
    data: Buffer.from("{}"),
    metadata: { contentType: "application/json" },
};

test("ack on the delivering channel", async (t) => {
    await t.test("should ack on the channel that delivered the message when the channel was replaced mid-delivery", async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        const handlerGate = gate();
        bus.subscribe("h", () => handlerGate.opened);
        await bus.consume();
        const delivering = conn.channels[0]!;

        const handling = delivering.deliver("m1");
        // Another path swaps the bus channel while the handler is still running
        const replacement = await conn.createChannel();
        priv(bus)["channel"] = replacement;
        handlerGate.open();
        await handling;

        assert.equal(delivering.acks.length, 1, "message must be acked on the channel that delivered it");
        assert.equal(replacement.acks.length, 0);
        assert.equal(replacement.closed, false, "replacement channel must not be killed by an unknown delivery tag");
        await bus.close();
    });

    await t.test("should drop the ack when the delivering channel closed mid-delivery", async () => {
        const conn = new FakeConnection();
        const bus = newBus(5);
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        const handlerGate = gate();
        bus.subscribe("h", () => handlerGate.opened);
        await bus.consume();
        const delivering = conn.channels[0]!;

        const handling = delivering.deliver("m1");
        delivering.kill();
        await until(() => priv(bus)["isReconnecting"] === false && conn.channels.length === 2);
        handlerGate.open();
        await handling;

        const recovered = conn.channels[1]!;
        assert.equal(delivering.acks.length, 0);
        assert.equal(recovered.acks.length, 0, "ack must not move to another channel");
        assert.equal(recovered.closed, false);
        assert.equal(liveConsumers(conn), 1);
        await bus.close();
    });

    await t.test("should publish the retry and ack on the delivering channel", async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        const handlerGate = gate();
        bus.subscribe("h", async () => { await handlerGate.opened; throw new Error("handler failed"); });
        await bus.consume();
        const delivering = conn.channels[0]!;

        const handling = delivering.deliver("m1");
        const replacement = await conn.createChannel();
        priv(bus)["channel"] = replacement;
        handlerGate.open();
        await handling;

        assert.equal(delivering.published.length, 1, "retry must be published on the delivering channel");
        assert.equal(delivering.acks.length, 1);
        assert.equal(replacement.published.length, 0);
        assert.equal(replacement.closed, false);
        await bus.close();
    });
});

test("single recovery owner", async (t) => {
    await t.test("should keep one consumer when the watchdog fires during channel reconnection", async () => {
        const first = new FakeConnection();
        const second = new FakeConnection();
        let current = first;
        const bus = newBus(50);
        await bus.connect(connectionModel(first), undefined, false, async () => connectionModel(current));
        bus.subscribe("h", async () => {});
        await bus.consume();

        current = second;
        first.kill();
        // Watchdog tick lands while the reconnect loop is waiting its backoff
        await (priv(bus)["checkConsumerAlive"] as () => Promise<void>).call(bus);
        await until(() => priv(bus)["isReconnecting"] === false);

        assert.equal(liveConsumers(first, second), 1, "exactly one live consumer after recovery");
        assert.equal(second.channels.filter((ch) => !ch.closed).length, 1, "one open channel after recovery");
        await bus.close();
    });

    await t.test("should keep one consumer when publish recreates the channel during reconnection", async () => {
        const first = new FakeConnection();
        const second = new FakeConnection();
        let current = first;
        const bus = newBus(50);
        await bus.connect(connectionModel(first), undefined, false, async () => connectionModel(current));
        bus.subscribe("h", async () => {});
        await bus.consume();

        current = second;
        first.kill();
        assert.equal(await bus.publish(event), true);
        await until(() => priv(bus)["isReconnecting"] === false);

        assert.equal(liveConsumers(first, second), 1, "exactly one live consumer after recovery");
        assert.equal(second.channels.filter((ch) => !ch.closed).length, 1, "replaced channels must be closed");
        await bus.close();
    });

    await t.test("should close the old channel without starting another reconnection when it is replaced", async () => {
        const first = new FakeConnection();
        const second = new FakeConnection();
        const bus = newBus(5);
        await bus.connect(connectionModel(first));
        bus.subscribe("h", async () => {});
        await bus.consume();
        const old = first.channels[0]!;

        // The old channel is still open at the broker when it gets replaced
        await bus.connect(connectionModel(second));

        assert.equal(old.closed, true, "old channel must be closed when replaced");
        assert.equal(priv(bus)["isReconnecting"], false, "intentional close must not start a reconnection");
        assert.equal(liveConsumers(first, second), 0, "the old consumer must die with its channel");
        await bus.close();
    });

    await t.test("should re-register the consumer when the broker cancels it", async () => {
        const conn = new FakeConnection();
        const bus = newBus(5);
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();
        const channel = conn.channels[0]!;

        // Broker-side cancel (queue process restarted): amqplib delivers null
        await channel.consumers[0]!(null);
        await until(() => priv(bus)["isReconnecting"] === false && bus.isConsumerHealthy());

        assert.equal(channel.consumers.length + (conn.channels[1]?.consumers.length ?? 0), 2);
        await bus.close();
    });

    await t.test("should keep retrying the consumer until the cancelled queue is back", async () => {
        const conn = new FakeConnection();
        const { logger, entries } = recordingLogger();
        const bus = newBus(5, logger);
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();

        // The queue process is restarting: the next 3 consume calls get 404
        conn.queue.missingFor = 3;
        await conn.channels[0]!.consumers[0]!(null);
        await until(() => priv(bus)["isReconnecting"] === false && bus.isConsumerHealthy());

        assert.equal(conn.queue.missingFor, 0, "every failed attempt was retried");
        assert.equal(liveConsumers(conn), 1, "exactly one consumer once the queue is back");
        assert.equal(await bus.publish(event), true);
        const warns = entries.filter((entry) => entry.level === "warn").map((entry) => entry.msg);
        assert.ok(warns.some((msg) => /cancelled by the broker/.test(msg)), `no warn for the cancel: ${JSON.stringify(warns)}`);
        await bus.close();
    });

    await t.test("should start the watchdog by default", async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        await bus.connect(connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();

        assert.ok(priv(bus)["watchdogTimer"], "watchdog must run without consumerCheckIntervalMs");
        await bus.close();
        assert.equal(priv(bus)["watchdogTimer"], undefined);
    });
});

test("watchdog", async (t) => {
    await t.test("should not stay stuck when a check never settles", { timeout: 3000 }, async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        priv(bus)["CONSUMER_CHECK_TIMEOUT_MS"] = 20;
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();
        conn.channels[0]!.checkQueueImpl = () => new Promise(() => {});

        await (priv(bus)["checkConsumerAlive"] as () => Promise<void>).call(bus);

        assert.equal(priv(bus)["isCheckingConsumer"], false);
        await bus.close();
    });

    await t.test("should skip while a reconnection is in progress", async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();
        let checks = 0;
        conn.channels[0]!.checkQueueImpl = async () => { checks++; return { consumerCount: 0 }; };

        priv(bus)["isReconnecting"] = true;
        await (priv(bus)["checkConsumerAlive"] as () => Promise<void>).call(bus);
        priv(bus)["isReconnecting"] = false;

        assert.equal(checks, 0);
        assert.equal(liveConsumers(conn), 1);
        await bus.close();
    });
});

test("publish during recovery", async (t) => {
    await t.test("should wait for an in-flight connect instead of dropping the event", async () => {
        const conn = new FakeConnection();
        const bus = newBus();

        const published = bus.publish(event);
        await new Promise((resolve) => setTimeout(resolve, 30));
        await bus.connect(connectionModel(conn));

        assert.equal(await published, true);
        await bus.close();
    });

    await t.test("should share one channel recreation between concurrent publishes", async () => {
        const conn = new FakeConnection();
        const bus = newBus();
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        (priv(bus)["closedChannels"] as WeakSet<object>).add(conn.channels[0]!);

        const results = await Promise.all(Array.from({ length: 10 }, () => bus.publish(event)));

        assert.deepEqual(results, Array(10).fill(true));
        assert.equal(conn.channels.length, 2, "one recreated channel for all concurrent publishes");
        await bus.close();
    });
});

test("observability", async (t) => {
    await t.test("isConsumerHealthy() should follow the consumer lifecycle", async () => {
        const conn = new FakeConnection();
        const bus = newBus(5);
        assert.equal(bus.isConsumerHealthy(), false);

        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        assert.equal(bus.isConsumerHealthy(), true, "a publish-only bus is healthy with a live channel");

        bus.subscribe("h", async () => {});
        assert.equal(bus.isConsumerHealthy(), false, "subscribers without a consumer are unhealthy");

        await bus.consume();
        assert.equal(bus.isConsumerHealthy(), true);

        conn.channels[0]!.kill();
        assert.equal(bus.isConsumerHealthy(), false);

        await until(() => priv(bus)["isReconnecting"] === false);
        assert.equal(bus.isConsumerHealthy(), true);
        await bus.close();
    });

    await t.test("should log the recovery attempt and its success at warn level", async () => {
        const conn = new FakeConnection();
        const { logger, entries } = recordingLogger();
        const bus = newBus(5, logger);
        await bus.connect(connectionModel(conn), undefined, false, async () => connectionModel(conn));
        bus.subscribe("h", async () => {});
        await bus.consume();

        conn.channels[0]!.kill();
        await until(() => priv(bus)["isReconnecting"] === false);

        const warns = entries.filter((entry) => entry.level === "warn").map((entry) => entry.msg);
        assert.ok(warns.some((msg) => /attempt 1\b/.test(msg)), `no warn for the first attempt: ${JSON.stringify(warns)}`);
        assert.ok(warns.some((msg) => /recovered/i.test(msg)), `no warn for the recovery: ${JSON.stringify(warns)}`);
        await bus.close();
    });
});
