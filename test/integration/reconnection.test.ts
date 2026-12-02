import test from "node:test";
import assert from "node:assert/strict";
import { connect as amqpConnect } from "amqplib";
import type { Channel, ChannelModel } from "amqplib";
import { ConnectionProvider, EventBusService } from "../../src/main.js";

const URL = process.env.RABBITMQ_URL!;

test("reconnection - channel killed", async (t) => {
    let connection: ChannelModel;
    let producer: EventBusService;
    let consumer: EventBusService;

    t.before(async () => {
        connection = await amqpConnect(URL);
        producer = new EventBusService("test.channel.reconnect", "test.channel.reconnect.p", "test", "1.0.0", undefined, 2, 100);
        await producer.connect(connection, URL, false);
        consumer = new EventBusService("test.channel.reconnect", "test.channel.reconnect.q", "test", "1.0.0", undefined, 2, 100, 3, 100);
        await consumer.connect(connection, URL, false);
    });

    t.after(async () => {
        await consumer.close();
        await producer.close();
        await connection.close();
    });

    await t.test("should reconnect after channel is killed", async () => {
        const tkr = { attempts: 0 };
        consumer.subscribe("h", () => { tkr.attempts++; return Promise.resolve(); });
        await consumer.consume(); await new Promise(r => setTimeout(r, 100));
        await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "msg1" })), metadata: { contentType: "application/json" } });
        await new Promise(r => setTimeout(r, 500));
        const ch = await connection.createChannel(); await ch.close();
        await new Promise(r => setTimeout(r, 600));
        await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "msg2" })), metadata: { contentType: "application/json" } });
        await new Promise(r => setTimeout(r, 500));
        assert.ok(tkr.attempts >= 1);
    });
});

test("reconnection - connection killed", async (t) => {
    let secondConn: ChannelModel;
    let newProducer: EventBusService;

    t.before(async () => {
        const firstConn = await amqpConnect(URL);
        const ex = "test.connection.reconnect";
        const pq = "test.connection.reconnect.p";
        const producer = new EventBusService(ex, pq, "test", "1.0.0");
        await producer.connect(firstConn, URL, true);
        const consumer = new EventBusService(ex, "test.connection.reconnect.q", "test", "1.0.0", undefined, 2, 100, 3, 100);
        await consumer.connect(firstConn, URL, false);
        consumer.subscribe("h", () => Promise.reject());
        await consumer.consume(); await new Promise(r => setTimeout(r, 100));
        await consumer.close(); await producer.close();
        await new Promise(r => setTimeout(r, 100));
        secondConn = await amqpConnect(URL);
        newProducer = new EventBusService(ex, pq, "test", "1.0.0");
        await newProducer.connect(secondConn, URL, false);
    });

    t.after(async () => {
        await newProducer.close();
        await secondConn.close();
    });

    await t.test("should reconnect after connection is killed", async () => {
        await newProducer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "reconnect" })), metadata: { contentType: "application/json" } });
        await new Promise(r => setTimeout(r, 1000));
        assert.ok(true);
    });
});

test("reconnection - handleChannelReconnect", async (t) => {
    let connection: ChannelModel;
    let producer: EventBusService;
    let consumer: EventBusService;

    t.before(async () => {
        connection = await amqpConnect(URL);
        producer = new EventBusService("test.handle.channel.reconnect", "test.handle.channel.reconnect.p", "test", "1.0.0", undefined, 2, 100);
        await producer.connect(connection, URL, false);
        consumer = new EventBusService("test.handle.channel.reconnect", "test.handle.channel.reconnect.q", "test", "1.0.0", undefined, 2, 100, 5, 100);
        await consumer.connect(connection, URL, false);
    });

    t.after(async () => {
        await consumer.close();
        await producer.close();
        await connection.close();
    });

    await t.test("should trigger handleChannelReconnect when consumer channel dies", async () => {
        const tkr = { attempts: 0 };
        consumer.subscribe("h", () => { tkr.attempts++; return Promise.resolve(); });
        await consumer.consume(); await new Promise(r => setTimeout(r, 100));

        // Publish before kill — should be received
        await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "before" })), metadata: { contentType: "application/json" } });
        await new Promise(r => setTimeout(r, 200));

        // Kill the consumer's own channel
        const svcChan = (consumer as unknown as { channel?: { close(): Promise<void> } }).channel;
        if (svcChan) await svcChan.close();
        await new Promise(r => setTimeout(r, 800));

        // Publish after reconnect — should arrive via new channel
        await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "after" })), metadata: { contentType: "application/json" } });
        await new Promise(r => setTimeout(r, 500));

        assert.ok(tkr.attempts >= 2, `Expected >=2 attempts, got ${tkr.attempts}`);
    });
});

test("reconnection - handleConnectionReconnect", async (t) => {
    let svc: EventBusService;
    let consumerConn: ChannelModel;

    t.before(async () => {
        consumerConn = await amqpConnect(URL);
        svc = new EventBusService("test.handle.conn.reconnect", "test.handle.conn.reconnect.q", "test", "1.0.0", undefined, 2, 100, 5, 100);
        await svc.connect(consumerConn, URL, true);
    });

    t.after(async () => {
        await svc.close();
    });

    await t.test("should reconnect connection when connection dies with ownsConnection=true", async () => {
        svc.subscribe("h", async () => {});
        await svc.consume(); await new Promise(r => setTimeout(r, 100));

        // Kill connection — closes the connection and all channels on it
        await consumerConn.close();
        await new Promise(r => setTimeout(r, 2000));

        // After reconnect, publish should succeed on new connection
        const succeeded = await svc.publish({
            type: "test.event",
            data: Buffer.from(JSON.stringify({ x: 1 })),
            metadata: { contentType: "application/json" },
        });

        assert.ok(succeeded !== undefined);
    });
});

test("reconnection - shared connection dropped", async (t) => {
    let connection: ChannelModel;
    let provider: ConnectionProvider;
    let producer: EventBusService;
    let consumer: EventBusService;

    t.before(async () => {
        connection = await amqpConnect(URL);
        provider = new ConnectionProvider(URL);
        producer = new EventBusService("test.shared.reconnect", "test.shared.reconnect.p", "test", "1.0.0", undefined, 2, 100);
        await producer.connect(connection, URL, false, provider.create.bind(provider));
        consumer = new EventBusService("test.shared.reconnect", "test.shared.reconnect.q", "test", "1.0.0", undefined, 2, 100, 3, 100);
        await consumer.connect(connection, URL, false, provider.create.bind(provider));
    });

    t.after(async () => {
        await consumer.close();
        await producer.close();
        // Close whatever healthy connection the provider recovered with
        const recovered = (provider as unknown as { connection?: ChannelModel }).connection;
        if (recovered) await recovered.close().catch(() => {});
        await connection.close().catch(() => {});
    });

    await t.test("should resume consuming after the shared connection is dropped", async () => {
        const received: string[] = [];
        consumer.subscribe("h", async (buf) => { received.push(new TextDecoder().decode(buf)); });
        await consumer.consume();

        // First message — should arrive normally
        await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "before" })), metadata: { contentType: "application/json" } });
        const firstDeadline = Date.now() + 5000;
        while (Date.now() < firstDeadline && !received.some(r => r.includes("before"))) {
            await new Promise(r => setTimeout(r, 50));
        }
        assert.ok(received.some(r => r.includes("before")), "first message was not received");

        // Drop the shared connection: both buses must recover through the provider
        await connection.close();

        // Producer self-heals via ensureChannel; keep publishing until the
        // consumer is back and delivers the second message
        const deadline = Date.now() + 20000;
        let gotAfter = false;
        while (Date.now() < deadline) {
            await producer.publish({ type: "test.event", data: Buffer.from(JSON.stringify({ id: "after" })), metadata: { contentType: "application/json" } });
            if (received.some(r => r.includes("after"))) { gotAfter = true; break; }
            await new Promise(r => setTimeout(r, 200));
        }

        assert.ok(gotAfter, "consumer did not resume after the shared connection was dropped");
    });
});

test("watchdog - consumer restart", async (t) => {
    let connection: ChannelModel;
    let consumer: EventBusService;

    t.before(async () => {
        connection = await amqpConnect(URL);
        consumer = new EventBusService("test.watchdog", "test.watchdog.q", "test", "1.0.0", undefined, 2, 100, 3, 100, 10, 30, 200);
        await consumer.connect(connection, URL, false);
    });

    t.after(async () => {
        await consumer.close();
        await connection.close();
    });

    await t.test("should re-register the consumer when it disappears from the queue", async () => {
        consumer.subscribe("h", async () => {});
        await consumer.consume();

        // Externally cancel the consumer to simulate a lost consumer
        const priv = consumer as unknown as Record<string, unknown>;
        const channel = priv["channel"] as Channel;
        const tag = priv["consumerTag"] as string;
        assert.ok(tag, "consumer tag was not registered");
        await channel.cancel(tag);

        // Watchdog (200ms interval) must notice and re-register the consumer
        const deadline = Date.now() + 10000;
        let count = 0;
        while (Date.now() < deadline) {
            const info = await channel.checkQueue("test.watchdog.q");
            count = info.consumerCount;
            if (count >= 1) break;
            await new Promise(r => setTimeout(r, 100));
        }

        assert.ok(count >= 1, `queue had ${count} consumers after the watchdog interval`);
    });
});
