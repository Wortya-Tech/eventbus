import test from "node:test";
import assert from "node:assert/strict";
import {
  ConnectionProvider,
  rabbitmqUrlWithHeartbeat,
} from "../../src/main.js";
import type { ChannelModel } from "amqplib";

test("rabbitmqUrlWithHeartbeat", async (t) => {
    await t.test("should append the heartbeat query parameter", () => {
        assert.equal(
            rabbitmqUrlWithHeartbeat("amqp://guest:guest@localhost:5672", 30),
            "amqp://guest:guest@localhost:5672?heartbeat=30",
        );
    });

    await t.test("should override an existing heartbeat value", () => {
        assert.equal(
            rabbitmqUrlWithHeartbeat("amqp://localhost:5672?heartbeat=5", 30),
            "amqp://localhost:5672?heartbeat=30",
        );
    });

    await t.test("should keep other existing query parameters and the vhost path", () => {
        assert.equal(
            rabbitmqUrlWithHeartbeat(
                "amqps://user:pass@host:5671/%2F?frameMax=131072",
                15,
            ),
            "amqps://user:pass@host:5671/%2F?frameMax=131072&heartbeat=15",
        );
    });

    await t.test("should return the input unchanged when the URL is not parseable", () => {
        assert.equal(rabbitmqUrlWithHeartbeat("not-a-url", 30), "not-a-url");
    });
});

test("ConnectionProvider", async (t) => {
    await t.test("should store the URL", () => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        assert.equal(provider.url, "amqp://localhost:5672");
    });

    await t.test("should use default logger if not provided", () => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        assert.equal(
            typeof (provider as unknown as Record<string, unknown>)["logger"],
            "object",
        );
    });

    await t.test("should accept custom logger", () => {
        const customLogger = {
            info: () => {},
            debug: () => {},
            warn: () => {},
            error: () => {},
        };
        const provider = new ConnectionProvider(
            "amqp://localhost:5672",
            customLogger as unknown as import("pino").Logger,
        );
        assert.strictEqual(
            (provider as unknown as Record<string, unknown>)["logger"],
            customLogger,
        );
    });

    await t.test("create() should return existing connection if alive", async () => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        const mockConn = { connection: { stream: { destroyed: false } } };
        (provider as unknown as Record<string, ChannelModel>)["connection"] =
            mockConn as unknown as ChannelModel;

        const result = await provider.create();
        assert.strictEqual(
            result as unknown as typeof mockConn,
            mockConn,
        );
    });

    await t.test("should share one connection attempt between concurrent create() calls", async (t) => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        const fakeConn = {
            on: t.mock.fn(),
        };
        const doConnect = t.mock.method(
            provider as unknown as {
                doConnect: (
                    options: { timeout: number; heartbeat: number },
                ) => Promise<ChannelModel>,
            },
            "doConnect",
            async () => fakeConn,
        );

        const [first, second] = await Promise.all([
            provider.create(),
            provider.create(),
        ]);

        assert.equal(doConnect.mock.callCount(), 1);
        assert.strictEqual(first, fakeConn);
        assert.strictEqual(second, fakeConn);
    });

    await t.test("should invalidate the cached connection when it closes", async (t) => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        let closeHandler: () => void = () => {};
        const firstConn = {
            on: t.mock.fn((event: string, handler: () => void) => {
                if (event === "close") closeHandler = handler;
            }),
        };
        const secondConn = {
            on: t.mock.fn(),
        };
        const doConnect = t.mock.method(
            provider as unknown as {
                doConnect: (
                    options: { timeout: number; heartbeat: number },
                ) => Promise<ChannelModel>,
            },
            "doConnect",
            async () => firstConn,
        );

        await provider.create();
        assert.equal(doConnect.mock.callCount(), 1);

        // Simulate the broker closing the shared connection
        closeHandler();

        doConnect.mock.mockImplementation(async () => secondConn);
        const next = await provider.create();

        assert.equal(doConnect.mock.callCount(), 2);
        assert.strictEqual(next, secondConn);
    });

    await t.test("should pass timeout and heartbeat options when connecting", async (t) => {
        const provider = new ConnectionProvider("amqp://localhost:5672", undefined, {
            heartbeat: 15,
            connectTimeout: 5000,
        });
        const fakeConn = {
            on: t.mock.fn(),
        };
        const doConnect = t.mock.method(
            provider as unknown as {
                doConnect: (
                    options: { timeout: number; heartbeat: number },
                ) => Promise<ChannelModel>,
            },
            "doConnect",
            async () => fakeConn,
        );

        await provider.create();

        assert.deepStrictEqual(doConnect.mock.calls[0]?.arguments[0], {
            timeout: 5000,
            heartbeat: 15,
        });
    });

    await t.test("should use default timeout and heartbeat options", async (t) => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        const fakeConn = {
            on: t.mock.fn(),
        };
        const doConnect = t.mock.method(
            provider as unknown as {
                doConnect: (
                    options: { timeout: number; heartbeat: number },
                ) => Promise<ChannelModel>,
            },
            "doConnect",
            async () => fakeConn,
        );

        await provider.create();

        assert.deepStrictEqual(doConnect.mock.calls[0]?.arguments[0], {
            timeout: 30000,
            heartbeat: 30,
        });
    });

    await t.test("should allow a new attempt after a failed connection", async (t) => {
        const provider = new ConnectionProvider("amqp://localhost:5672");
        const doConnect = t.mock.method(
            provider as unknown as {
                doConnect: (
                    options: { timeout: number; heartbeat: number },
                ) => Promise<ChannelModel>,
            },
            "doConnect",
            async () => {
                throw new Error("broker down");
            },
        );

        await assert.rejects(() => provider.create(), /broker down/);

        const fakeConn = {
            on: t.mock.fn(),
        };
        doConnect.mock.mockImplementation(
            async () => fakeConn as unknown as ChannelModel,
        );
        const result = await provider.create();

        assert.equal(doConnect.mock.callCount(), 2);
        assert.strictEqual(result, fakeConn);
    });
});
