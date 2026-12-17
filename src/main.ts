import type {
  Channel,
  ChannelModel,
  Message,
  MessageProperties,
} from "amqplib";
import type { Logger } from "pino";
import { connect as rabbitmqConnect } from "amqplib";
import { randomUUID } from "node:crypto";
import { pino } from "pino";
import { setTimeout } from "node:timers/promises";

/**
 * Event payload to be published to the event bus.
 */
export type EventPublish = {
  type: string;
  data: Buffer;
  metadata: {
    contentType: string;
    timestamp?: number;
    contentEncoding?: string;
    correlationId?: string;
    persistent?: boolean;
  };
};

/**
 * Message handler function for processing consumed messages.
 */
export type MessageHandler = (
  data: Buffer,
  metadata: MessageProperties,
) => Promise<void>;

// Store intentional close state at connection level using WeakMap
const intentionalCloseMap = new WeakMap<ChannelModel, boolean>();

// Store intentional close state at channel level using WeakMap
const intentionalChannelCloseMap = new WeakMap<Channel, boolean>();

/**
 * Appends the heartbeat query parameter to an AMQP URL. amqplib reads the
 * heartbeat from the URL query string when connecting with a string URL,
 * not from the socket options.
 */
export function rabbitmqUrlWithHeartbeat(
  url: string,
  heartbeat: number,
): string {
  try {
    const parsed = new URL(url);
    parsed.searchParams.set("heartbeat", String(heartbeat));
    return parsed.toString();
  } catch {
    // Not parseable as a URL (e.g. missing protocol): leave it untouched
    return url;
  }
}

/**
 * Rejects when `promise` does not settle within `ms`. The original promise
 * keeps running; only the caller stops waiting for it.
 */
function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = globalThis.setTimeout(
      () => reject(new Error(`${label} timed out after ${ms}ms`)),
      ms,
    );
  });
  return Promise.race([promise, timeout]).finally(() => {
    globalThis.clearTimeout(timer);
  });
}

/**
 * Provides a shared RabbitMQ connection that can be reused across multiple services.
 * @example
 * ```ts
 * const provider = new ConnectionProvider("amqp://localhost");
 * const connection = await provider.create();
 * ```
 */
export class ConnectionProvider {
  private connection?: ChannelModel;
  private connecting?: Promise<ChannelModel>;
  private readonly logger: Logger;
  private readonly heartbeat: number;
  private readonly connectTimeout: number;

  constructor(
    public readonly url: string,
    logger?: Logger,
    options?: {
      heartbeat?: number;
      connectTimeout?: number;
    },
  ) {
    this.logger = logger ?? pino({ level: "silent" });
    this.heartbeat = options?.heartbeat ?? 30;
    this.connectTimeout = options?.connectTimeout ?? 30000;
  }

  private isConnectionAlive(conn: ChannelModel): boolean {
    try {
      if (!conn) return false;
      const con = conn as { connection?: { stream?: { destroyed?: boolean } } };
      if (!con.connection) return false;
      if (!con.connection.stream) return false;
      return !con.connection.stream.destroyed;
    } catch {
      return false;
    }
  };

  private attachConnectionListeners(connection: ChannelModel): void {
    connection.on("error", (err: unknown) => {
      this.logger.error({ err }, "RabbitMQ connection error in provider");
    });
    connection.on("close", () => {
      this.logger.warn(
        "RabbitMQ connection closed, invalidating cached connection",
      );
      if (this.connection === connection) {
        this.connection = undefined;
      }
    });
  }

  private doConnect(options: {
    timeout: number;
    heartbeat: number;
  }): Promise<ChannelModel> {
    return rabbitmqConnect(
      rabbitmqUrlWithHeartbeat(this.url, options.heartbeat),
      {
        timeout: options.timeout,
      },
    );
  }

  private async settleConnection(
    pending: Promise<ChannelModel>,
  ): Promise<ChannelModel> {
    try {
      const connection = await pending;
      this.connection = connection;
      this.attachConnectionListeners(connection);
      return connection;
    } finally {
      this.connecting = undefined;
    }
  }

  /**
   * Creates or returns an existing RabbitMQ connection.
   * Reuses the connection if it's still alive, otherwise creates a new one.
   * Concurrent calls made while a connection is being established share the
   * same attempt (single-flight) instead of opening multiple connections.
   * @returns Promise resolving to a RabbitMQ ChannelModel (Connection)
   * @example
   * ```ts
   * const connection = await provider.create();
   * ```
   */
  async create(): Promise<ChannelModel> {
    if (this.connection && this.isConnectionAlive(this.connection)) {
      return this.connection;
    }
    if (this.connecting) {
      this.logger.debug("Connection attempt already in progress, sharing it");
      return this.connecting;
    }
    this.logger.info("Creating new RabbitMQ connection from provider");
    const url = new URL(this.url);
    this.logger.debug({ url: url.host }, "Connection domain");
    const pending = this.doConnect({
      timeout: this.connectTimeout,
      heartbeat: this.heartbeat,
    });
    this.connecting = this.settleConnection(pending);
    return this.connecting;
  };
}

/**
 * Event bus service for publishing and consuming RabbitMQ messages with retry and dead letter queue support.
 * Uses a fanout exchange strategy where each event has a dedicated queue.
 * @example
 * ```ts
 * const bus = new EventBusService(
 *   "user-events",
 *   "email-service-queue",
 *   "email-service",
 *   "1.0.0"
 * );
 * ```
 */
export class EventBusService {
  private connection?: ChannelModel;
  private channel?: Channel;
  /** In-flight channel creation (connect or recreation), shared by every caller. */
  private channelPromise?: Promise<Channel>;
  /** Channel the consumer is registered on; acks always go to the delivering channel. */
  private consumerChannel?: Channel;
  private consumerStarting?: Promise<void>;
  /** Set by consume(): recovery re-registers the consumer only for buses that consume. */
  private consumerRequested: boolean;
  private readonly closedChannels = new WeakSet<Channel>();
  private readonly closedConnections = new WeakSet<ChannelModel>();
  private readonly trackedConnections = new WeakSet<ChannelModel>();
  private readonly deadLetterExchange: string;
  private readonly retryExchange: string;
  private readonly subscribers: Map<string, MessageHandler>;
  private readonly MAX_RETRIES: number;
  private readonly RETRY_DELAY: number;
  private readonly logger: Logger;
  /**
   * Deprecated: kept for backward compatibility with the constructor signature.
   * Reconnection is now unlimited, with exponential backoff capped at
   * MAX_RECONNECT_DELAY, so the consumer never gives up permanently.
   */
  private readonly MAX_CONNECTION_RETRIES: number;
  private readonly INITIAL_RECONNECT_DELAY: number;
  private readonly MAX_RECONNECT_DELAY: number;
  private readonly CONNECT_TIMEOUT: number;
  private readonly HEARTBEAT: number;
  private readonly CONSUMER_CHECK_INTERVAL_MS: number;
  /** A watchdog check that takes longer than this is abandoned, so the next tick can run. */
  private readonly CONSUMER_CHECK_TIMEOUT_MS: number;
  /** How long publish() waits for a channel being (re)created before giving up. */
  private readonly PUBLISH_RECOVERY_TIMEOUT_MS: number;
  private readonly CHANNEL_CLOSE_TIMEOUT_MS: number;
  /** Reconnect attempts are logged at warn on the first attempt and every Nth after it. */
  private readonly RECONNECT_WARN_EVERY: number;
  private readonly PREFETCH: number;
  private isReconnecting: boolean;
  private rabbitmqUrl?: string;
  private consumerTag?: string;
  private ownsConnection: boolean;
  private connectionProvider?: () => Promise<ChannelModel>;
  private watchdogTimer?: NodeJS.Timeout;
  private isCheckingConsumer: boolean;
  private isClosed: boolean;

  /**
   * Creates a new event bus service instance.
   * @param exchangeName - The name of the RabbitMQ exchange to use.
   * @param queueName - The name of the queue to bind messages to.
   * @param source - The source of the events (e.g., service name).
   * @param version - The version of the event source.
   * @param logger - Optional logger instance. Defaults to silent pino logger.
   * @param maxRetries - Maximum number of retry attempts for failed messages. Defaults to 3.
   * @param retryDelay - Delay between retry attempts in milliseconds. Defaults to 5000.
   * @param maxConnectionRetries - Deprecated, ignored: connection reconnection is now unlimited with capped exponential backoff. Kept for backward compatibility. Defaults to 10.
   * @param initialReconnectDelay - Initial delay between reconnection attempts in milliseconds. Defaults to 1000.
   * @param prefetch - Maximum number of unacknowledged messages delivered at once. Defaults to 10.
   * @param heartbeat - Heartbeat interval in seconds negotiated with the broker. Defaults to 30.
   * @param consumerCheckIntervalMs - Consumer watchdog interval in milliseconds. While the bus consumes, it periodically checks that it still has a consumer on its channel and re-registers it if it was lost (a safety net for cancels the broker never reports). 0 disables it. Defaults to 60000.
   * @example
   * ```ts
   * const bus = new EventBusService(
   *   "order-exchange",
   *   "inventory-queue",
   *   "inventory-service",
   *   "1.0.0"
   * );
   * ```
   */
  constructor(
    private readonly exchangeName: string,
    private readonly queueName: string,
    private readonly source: string,
    private readonly version: string,
    logger?: Logger,
    maxRetries: number = 3,
    retryDelay: number = 5000,
    maxConnectionRetries: number = 10,
    initialReconnectDelay: number = 1000,
    prefetch: number = 10,
    heartbeat: number = 30,
    consumerCheckIntervalMs: number = 60000,
  ) {
    this.MAX_RETRIES = maxRetries;
    this.RETRY_DELAY = retryDelay;
    this.MAX_CONNECTION_RETRIES = maxConnectionRetries;
    this.INITIAL_RECONNECT_DELAY = initialReconnectDelay;
    this.MAX_RECONNECT_DELAY = 60000;
    this.CONNECT_TIMEOUT = 30000;
    this.HEARTBEAT = heartbeat;
    this.CONSUMER_CHECK_INTERVAL_MS = consumerCheckIntervalMs;
    this.CONSUMER_CHECK_TIMEOUT_MS = 30000;
    this.PUBLISH_RECOVERY_TIMEOUT_MS = 5000;
    this.CHANNEL_CLOSE_TIMEOUT_MS = 5000;
    this.RECONNECT_WARN_EVERY = 10;
    this.PREFETCH = prefetch;
    this.deadLetterExchange = `${this.queueName}.dlx`;
    this.retryExchange = `${this.queueName}.retry`;
    this.subscribers = new Map();
    this.logger = logger ?? pino({ level: "silent" });
    this.isReconnecting = false;
    this.isCheckingConsumer = false;
    this.isClosed = false;
    this.ownsConnection = false;
    this.consumerRequested = false;
  }

  /**
   * Subscribes a message handler to a specific key.
   * If the key already has a handler, it will be overwritten.
   * @param key - The key to associate the handler with.
   * @param handler - The async message handler function.
   * @example
   * ```ts
   * bus.subscribe("user.created", async (data, metadata) => {
   *   const user = JSON.parse(data.toString());
   *   console.log("User created:", user);
   * });
   * ```
   */
  subscribe(key: string, handler: MessageHandler): void {
    if (this.subscribers.has(key)) {
      this.logger.info(`channel ${key} alredy subscribed`);
    } else {
      this.logger.info(`channel ${key} subscribed`);
      this.subscribers.set(key, handler);
    }
  }

  /**
   * Unsubscribes the handler associated with the given key.
   * @param key - The key to unsubscribe from.
   * @example
   * ```ts
   * bus.unsubscribe("user.created");
   * ```
   */
  unsubscribe(key: string): void {
    this.subscribers.delete(key);
  }

  /**
   * Connects to RabbitMQ and sets up exchanges, queues, and event handlers.
   * @param connection - The RabbitMQ connection to use.
   * @param rabbitmqUrl - Optional RabbitMQ URL for reconnection.
   * @param ownsConnection - Whether this service owns the connection. Defaults to false.
   * @param connectionProvider - Optional function to provide fresh connections for reconnection.
   * @example
   * ```ts
   * const connection = await amqp.connect("amqp://localhost");
   * await bus.connect(connection, "amqp://localhost", true);
   * ```
   */
  async connect(
    connection: ChannelModel,
    rabbitmqUrl?: string,
    ownsConnection: boolean = false,
    connectionProvider?: () => Promise<ChannelModel>,
  ): Promise<void> {
    if (!connection) {
      throw new Error("Cannot connect");
    }
    this.connection = connection;
    this.ownsConnection = ownsConnection;
    this.connectionProvider = connectionProvider;
    this.isClosed = false;
    if (rabbitmqUrl) {
      this.rabbitmqUrl = rabbitmqUrl;
    }
    this.trackConnection(connection);

    // Publishes issued while connecting wait for this channel instead of failing
    const pending = this.buildChannel(connection).then(async (channel) => {
      await this.installChannel(channel);
      return channel;
    });
    this.channelPromise = pending;
    try {
      await pending;
    } finally {
      if (this.channelPromise === pending) {
        this.channelPromise = undefined;
      }
    }
  }

  private isConnectionAlive(connection?: ChannelModel): boolean {
    try {
      if (!connection) return false;
      if (this.closedConnections.has(connection)) return false;
      const con = connection as {
        connection?: { stream?: { destroyed?: boolean } };
      };
      if (!con.connection) return false;
      if (!con.connection.stream) return false;
      return !con.connection.stream.destroyed;
    } catch {
      return false;
    }
  }

  private isChannelHealthy(channel?: Channel): boolean {
    try {
      if (!channel) return false;
      if (this.closedChannels.has(channel)) return false;
      const ch = channel as {
        connection?: { stream?: { destroyed?: boolean } };
      };
      if (!ch.connection) return false;
      if (!ch.connection.stream) return false;
      return !ch.connection.stream.destroyed;
    } catch {
      return false;
    }
  }

  /**
   * Listens to a connection once per bus: marks it closed as soon as the
   * broker drops it and, for owned connections, starts recovery.
   */
  private trackConnection(connection: ChannelModel): void {
    if (
      this.trackedConnections.has(connection) ||
      typeof (connection as { on?: unknown }).on !== "function"
    ) {
      return;
    }
    this.trackedConnections.add(connection);

    // An "error" event without a listener would crash the process; the
    // "close" event that always follows drives the recovery.
    connection.on("error", (err: unknown) => {
      this.logger.error({ err }, "RabbitMQ connection error");
    });

    connection.on("close", () => {
      this.closedConnections.add(connection);
      if (intentionalCloseMap.get(connection) || this.isClosed) {
        this.logger.info("RabbitMQ connection closed intentionally");
        return;
      }
      if (connection !== this.connection) {
        this.logger.info("A previous RabbitMQ connection closed, ignoring");
        return;
      }
      this.logger.warn("RabbitMQ connection closed unexpectedly");
      // Shared connections are recovered through the close of their channels
      if (this.ownsConnection) {
        void this.handleConnectionReconnect();
      }
    });
  }

  /**
   * Registers the channel event handlers that drive reconnection.
   * Only the close of the bus's current channel starts a recovery: channels
   * already replaced, or closed on purpose, are ignored.
   */
  private setupChannelHandlers(channel: Channel): void {
    // amqplib always emits "close" after "error", so recovery starts there
    channel.on("error", (err: unknown) => {
      this.logger.error({ err }, "RabbitMQ channel error");
    });

    channel.on("close", () => {
      this.closedChannels.add(channel);
      if (intentionalChannelCloseMap.get(channel)) {
        this.logger.info("RabbitMQ channel closed intentionally");
        return;
      }
      if (channel !== this.channel) {
        this.logger.info("A replaced RabbitMQ channel closed, ignoring");
        return;
      }
      this.logger.warn("RabbitMQ channel closed unexpectedly");
      this.clearConsumer();
      if (!this.isClosed) {
        void this.handleChannelReconnect();
      }
    });
  }

  private async assertTopology(channel: Channel): Promise<void> {
    // Setup main exchange
    await channel.assertExchange(this.exchangeName, "fanout", {
      durable: true,
    });

    // Setup DLX exchange (direct to avoid redistributing to all queues)
    await channel.assertExchange(this.deadLetterExchange, "direct", {
      durable: true,
    });

    // Setup retry exchange
    await channel.assertExchange(this.retryExchange, "fanout", {
      durable: true,
    });
  }

  /**
   * Exponential backoff with a hard cap, so reconnection attempts never wait
   * longer than MAX_RECONNECT_DELAY between each other.
   */
  private reconnectDelay(attempt: number): number {
    return Math.min(
      this.INITIAL_RECONNECT_DELAY * Math.pow(2, attempt - 1),
      this.MAX_RECONNECT_DELAY,
    );
  }

  /** Opens a channel with handlers, exchanges and queues; closes it if setup fails. */
  private async buildChannel(connection: ChannelModel): Promise<Channel> {
    const channel = await connection.createChannel();
    this.setupChannelHandlers(channel);
    try {
      await this.assertTopology(channel);
      await this.createQueueInternal(channel);
      return channel;
    } catch (error) {
      await this.closeChannelQuietly(channel);
      throw error;
    }
  }

  /**
   * Makes `channel` the bus channel. The previous channel is closed on
   * purpose (its close does not start a reconnection), which also cancels
   * its consumer at the broker, so two consumers never live side by side.
   */
  private async installChannel(channel: Channel): Promise<void> {
    if (this.isClosed) {
      await this.closeChannelQuietly(channel);
      throw new Error("Event bus is closed");
    }
    const previous = this.channel;
    this.channel = channel;
    if (this.consumerChannel !== channel) {
      this.clearConsumer();
    }
    if (previous && previous !== channel) {
      await this.closeChannelQuietly(previous);
    }
  }

  private async closeChannelQuietly(channel: Channel): Promise<void> {
    intentionalChannelCloseMap.set(channel, true);
    if (this.closedChannels.has(channel)) {
      return;
    }
    this.closedChannels.add(channel);
    try {
      await withTimeout(
        channel.close(),
        this.CHANNEL_CLOSE_TIMEOUT_MS,
        "Closing channel",
      );
    } catch (error) {
      this.logger.debug({ error }, "Channel was already closed");
    }
  }

  private clearConsumer(): void {
    this.consumerTag = undefined;
    this.consumerChannel = undefined;
    this.consumerStarting = undefined;
  }

  private wantsConsumer(): boolean {
    return this.consumerRequested && this.subscribers.size > 0;
  }

  private hasConsumerOn(channel: Channel): boolean {
    return this.consumerChannel === channel && !!this.consumerTag;
  }

  /**
   * Returns the current connection, or a fresh one from the provider (or the
   * URL, when there is no provider and the current connection is dead).
   */
  private async obtainConnection(): Promise<ChannelModel> {
    if (this.connectionProvider) {
      try {
        this.connection = await this.connectionProvider();
      } catch (error) {
        if (!this.isConnectionAlive(this.connection)) {
          // The caller (reconnect loop or publish) reports the failure
          throw error;
        }
        this.logger.warn(
          { error },
          "Failed to get connection from provider, using the current one",
        );
      }
    } else if (!this.isConnectionAlive(this.connection) && this.rabbitmqUrl) {
      this.logger.info("Reconnecting connection directly...");
      this.connection = await rabbitmqConnect(
        rabbitmqUrlWithHeartbeat(this.rabbitmqUrl, this.HEARTBEAT),
        {
          timeout: this.CONNECT_TIMEOUT,
        },
      );
      // The bus created this connection itself, so it owns it
      this.ownsConnection = true;
    }

    const connection = this.connection;
    if (!connection || !this.isConnectionAlive(connection)) {
      throw new Error("No healthy connection available");
    }
    this.trackConnection(connection);
    return connection;
  }

  /**
   * Returns a healthy channel. Every caller (publish, consume, watchdog,
   * reconnect loop) shares a single in-flight creation, so concurrent callers
   * never open competing channels.
   */
  private ensureChannel(): Promise<Channel> {
    if (this.channelPromise) {
      return this.channelPromise;
    }
    if (this.channel && this.isChannelHealthy(this.channel)) {
      return Promise.resolve(this.channel);
    }
    const pending = this.recreateChannel();
    this.channelPromise = pending;
    const clear = () => {
      if (this.channelPromise === pending) {
        this.channelPromise = undefined;
      }
    };
    pending.then(clear, clear);
    return pending;
  }

  private async recreateChannel(): Promise<Channel> {
    // While the reconnect loop runs it reports progress itself; publishes
    // retrying in the meantime would otherwise log on every attempt
    const level = this.isReconnecting ? "debug" : "warn";
    this.logger[level]("Channel is not healthy, recreating it");
    const connection = await this.obtainConnection();
    const channel = await this.buildChannel(connection);
    await this.installChannel(channel);

    if (this.wantsConsumer()) {
      try {
        await this.startConsumer(channel);
      } catch (error) {
        // Publishing can go on; the reconnect loop keeps trying the consumer
        this.logger.warn(
          { error },
          "Failed to restart the consumer after channel recreation",
        );
        if (!this.isClosed) {
          void this.handleChannelReconnect();
        }
      }
    }

    this.logger.info("Channel recreated successfully");
    return channel;
  }

  /**
   * The single recovery loop for channel and connection loss. It retries
   * forever with capped backoff until the bus has a healthy channel and, for
   * consuming buses, a consumer registered on it.
   */
  private async handleChannelReconnect(): Promise<void> {
    if (this.isReconnecting) {
      this.logger.info("Reconnection already in progress, skipping");
      return;
    }
    if (this.isClosed) {
      return;
    }

    this.isReconnecting = true;
    const startedAt = Date.now();
    try {
      // Retry indefinitely: a permanently dead consumer is worse than
      // retrying forever, so there is no "giving up" anymore.
      for (let attempt = 1; ; attempt++) {
        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping reconnection");
          return;
        }
        const delay = this.reconnectDelay(attempt);
        const message = `Attempting to recover RabbitMQ channel for queue ${this.queueName} (attempt ${attempt}) in ${delay}ms`;
        if (attempt === 1 || attempt % this.RECONNECT_WARN_EVERY === 0) {
          this.logger.warn(message);
        } else {
          this.logger.info(message);
        }

        await setTimeout(delay);

        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping reconnection");
          return;
        }

        if (
          !this.connectionProvider &&
          !this.rabbitmqUrl &&
          !this.isConnectionAlive(this.connection)
        ) {
          this.logger.error(
            "No recovery path available (no connectionProvider and no rabbitmqUrl). Stopping channel reconnection.",
          );
          return;
        }

        try {
          const channel = await this.ensureChannel();
          if (this.wantsConsumer() && !this.hasConsumerOn(channel)) {
            await this.startConsumer(channel);
          }
          if (this.channel !== channel || this.closedChannels.has(channel)) {
            throw new Error("Channel was lost during recovery");
          }

          this.logger.warn(
            { attempts: attempt, durationMs: Date.now() - startedAt, consumer: this.wantsConsumer() },
            `RabbitMQ channel for queue ${this.queueName} recovered after ${attempt} attempt(s)`,
          );
          return;
        } catch (error) {
          this.logger.error(
            { error, attempt },
            `Failed to recover RabbitMQ channel for queue ${this.queueName}`,
          );
        }
      }
    } finally {
      this.isReconnecting = false;
    }
  }

  /**
   * Recovery after an owned connection is lost. Uses the same loop as channel
   * loss, so both events converge on a single recovery.
   */
  private async handleConnectionReconnect(): Promise<void> {
    if (!this.rabbitmqUrl && !this.connectionProvider) {
      this.logger.error(
        "No rabbitmqUrl or connectionProvider available for reconnection. Stopping connection reconnection.",
      );
      return;
    }
    await this.handleChannelReconnect();
  }

  private async createQueueInternal(channel: Channel): Promise<void> {
    // Create DLQ (bind with queueName as routing key to prevent redistribution)
    const dlqName = `${this.queueName}.dlq`;
    await channel.assertQueue(dlqName, {
      durable: true,
    });
    await channel.bindQueue(dlqName, this.deadLetterExchange, this.queueName);

    // Create retry queue (route back to main exchange and queue on retry)
    const retryQueueName = `${this.queueName}.retry`;
    await channel.assertQueue(retryQueueName, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": this.exchangeName,
        "x-dead-letter-routing-key": this.queueName,
        "x-message-ttl": this.RETRY_DELAY,
      },
    });
    await channel.bindQueue(retryQueueName, this.retryExchange, "");

    // Create main queue with DLQ configuration (use queueName as routing key)
    await channel.assertQueue(this.queueName, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": this.deadLetterExchange,
        "x-dead-letter-routing-key": this.queueName,
      },
    });

    // Bind queue to exchange
    await channel.bindQueue(this.queueName, this.exchangeName, "");
  }

  /**
   * Returns whether the bus currently has a healthy connection and channel.
   * Useful for application-level health checks.
   * @example
   * ```ts
   * if (!bus.isHealthy()) {
   *   // report unhealthy to the orchestrator
   * }
   * ```
   */
  isHealthy(): boolean {
    return (
      this.isConnectionAlive(this.connection) &&
      this.isChannelHealthy(this.channel)
    );
  }

  /**
   * Like isHealthy(), and when the bus has subscribers, also requires a
   * consumer registered on the current channel. Wire it to the service's
   * health endpoint so the orchestrator replaces a task whose consumer is
   * gone instead of leaving it running without consuming.
   * @example
   * ```ts
   * app.get("/health", (_req, res) => {
   *   res.status(bus.isConsumerHealthy() ? 200 : 503).end();
   * });
   * ```
   */
  isConsumerHealthy(): boolean {
    if (!this.isHealthy()) {
      return false;
    }
    if (this.subscribers.size === 0) {
      return true;
    }
    return !!this.channel && this.hasConsumerOn(this.channel);
  }

  private startWatchdog(): void {
    if (this.CONSUMER_CHECK_INTERVAL_MS <= 0 || this.watchdogTimer) {
      return;
    }
    this.watchdogTimer = setInterval(() => {
      void this.checkConsumerAlive();
    }, this.CONSUMER_CHECK_INTERVAL_MS);
    // Unref so the watchdog never keeps the process alive by itself
    this.watchdogTimer.unref();
    this.logger.info(
      `Consumer watchdog started (interval ${this.CONSUMER_CHECK_INTERVAL_MS}ms)`,
    );
  }

  private stopWatchdog(): void {
    if (this.watchdogTimer) {
      clearInterval(this.watchdogTimer);
      this.watchdogTimer = undefined;
    }
  }

  /**
   * Periodic safety net: re-registers the consumer when it is gone from a
   * healthy channel. It never replaces the channel itself: a dead channel is
   * handed to the reconnect loop, and the check is skipped while that loop
   * (or any channel creation) is running. Each check is bounded by a timeout
   * so a call that never settles cannot stop the watchdog.
   */
  private async checkConsumerAlive(): Promise<void> {
    if (
      this.isCheckingConsumer ||
      this.isReconnecting ||
      this.channelPromise ||
      this.isClosed ||
      !this.wantsConsumer()
    ) {
      return;
    }
    this.isCheckingConsumer = true;
    try {
      await withTimeout(
        this.runConsumerCheck(),
        this.CONSUMER_CHECK_TIMEOUT_MS,
        "Watchdog consumer check",
      );
    } catch (error) {
      this.logger.warn({ error }, "Watchdog consumer check failed");
    } finally {
      this.isCheckingConsumer = false;
    }
  }

  private async runConsumerCheck(): Promise<void> {
    const channel = this.channel;
    if (!channel || !this.isChannelHealthy(channel)) {
      this.logger.warn("Watchdog found no healthy channel, starting recovery");
      void this.handleChannelReconnect();
      return;
    }

    const queueInfo = await channel.checkQueue(this.queueName);
    if (this.isReconnecting || this.channel !== channel) {
      // Recovery took over while the check was running
      return;
    }
    // consumerCount alone is not enough: other replicas' consumers count too
    if (queueInfo.consumerCount === 0 || !this.hasConsumerOn(channel)) {
      this.logger.warn(
        "Watchdog detected a missing consumer, restarting consumer",
      );
      this.clearConsumer();
      await this.startConsumer(channel);
      this.logger.warn("Watchdog re-registered the consumer");
    }
  }

  /**
   * Registers the consumer on `channel` unless it is already registered (or
   * being registered) there.
   */
  private async startConsumer(channel: Channel): Promise<void> {
    if (this.consumerChannel === channel) {
      if (this.consumerTag) return;
      if (this.consumerStarting) return this.consumerStarting;
    }
    this.clearConsumer();
    this.consumerChannel = channel;

    const starting = (async () => {
      await channel.prefetch(this.PREFETCH);
      const result = await channel.consume(
        this.queueName,
        (msg: Message | null) =>
          this.onMessage(channel, msg).catch((error: unknown) => {
            this.logger.error({ error }, "Unexpected error handling a delivery");
          }),
      );
      if (this.consumerChannel === channel) {
        this.consumerTag = result.consumerTag;
      }
    })();
    this.consumerStarting = starting;
    try {
      await starting;
    } catch (error) {
      if (this.consumerChannel === channel) {
        this.clearConsumer();
      }
      throw error;
    } finally {
      if (this.consumerStarting === starting) {
        this.consumerStarting = undefined;
      }
    }
  }

  /**
   * Starts consuming messages from the queue and dispatching them to registered handlers.
   * Implements retry logic with configurable delay and dead letter queue for failed messages.
   * @example
   * ```ts
   * await bus.consume();
   * ```
   */
  async consume(): Promise<void> {
    this.consumerRequested = true;
    // Ensure we have a healthy channel before consuming
    const channel = await this.ensureChannel();
    await this.startConsumer(channel);
    this.startWatchdog();
  }

  /**
   * Handles one delivery. Ack, nack and the retry publish always go to the
   * channel that delivered the message: a delivery tag is only valid there,
   * and acking it on another channel makes the broker close that channel
   * with 406 PRECONDITION_FAILED.
   */
  private async onMessage(channel: Channel, msg: Message | null): Promise<void> {
    if (!msg) {
      this.handleConsumerCancelled(channel);
      return;
    }

    this.logger.info(
      msg.properties,
      `Received message of type ${msg.properties.contentType}`,
    );

    try {
      const retryCount = (msg.properties.headers?.["x-retry-count"] ||
        0) as number;

      // Execute all handlers
      const handlers = Array.from(this.subscribers.values());
      const results = await Promise.allSettled(
        handlers.map((handler) => handler(msg.content, msg.properties)),
      );

      // Check if any handlers failed
      const hasFailures = results.some(
        (result) => result.status === "rejected",
      );

      if (hasFailures) {
        if (retryCount >= this.MAX_RETRIES) {
          // Send to dead letter queue by rejecting without requeue
          this.logger.warn(
            msg.properties,
            `Message exceeded maximum retries (${this.MAX_RETRIES}), sending to DLQ`,
          );
          this.settle(channel, "nack", () => channel.nack(msg, false, false));
        } else {
          // Publish to retry exchange with incremented counter
          this.logger.info(
            msg.properties,
            `Retrying message (attempt ${retryCount + 1} of ${this.MAX_RETRIES})`,
          );
          const headers = {
            ...msg.properties.headers,
            "x-retry-count": retryCount + 1,
            "x-first-death-exchange": this.exchangeName,
            "x-first-death-queue": this.queueName,
          };

          this.settle(channel, "retry", () => {
            channel.publish(this.retryExchange, "", msg.content, {
              ...msg.properties,
              headers,
            });
            channel.ack(msg);
          });
        }
      } else {
        this.logger.info(msg.properties, "Message success delivey");
        this.settle(channel, "ack", () => channel.ack(msg));
      }
    } catch (error) {
      this.logger.error(
        { error, propreties: msg.properties },
        `Error processing message`,
      );
      // On unexpected errors, send directly to DLQ
      this.settle(channel, "nack", () => channel.nack(msg, false, false));
    }
  }

  /**
   * Runs an ack/nack on the delivering channel. If that channel is gone the
   * message is left unacknowledged: the broker requeues it and redelivers it
   * to the recovered consumer.
   */
  private settle(channel: Channel, action: string, run: () => void): void {
    if (this.closedChannels.has(channel)) {
      this.logger.warn(
        `Delivering channel closed before ${action}; the broker will redeliver the message`,
      );
      return;
    }
    try {
      run();
    } catch (error) {
      this.logger.warn(
        { error },
        `Could not ${action} the message on its channel; the broker will redeliver it`,
      );
    }
  }

  /**
   * amqplib calls the consumer with null when the broker cancels it (for
   * example, the queue process restarted during broker maintenance). The
   * channel stays open, so nothing else would notice the consumer is gone.
   */
  private handleConsumerCancelled(channel: Channel): void {
    if (channel !== this.consumerChannel) {
      return;
    }
    this.logger.warn(
      `Consumer for queue ${this.queueName} was cancelled by the broker, re-registering it`,
    );
    this.clearConsumer();
    if (!this.isClosed) {
      void this.handleChannelReconnect();
    }
  }

  /**
   * Publishes an event to the exchange.
   * If the channel is being (re)created, waits for it (up to
   * PUBLISH_RECOVERY_TIMEOUT_MS) instead of dropping the event.
   * @param event - The event payload to publish.
   * @returns True if the event was published successfully.
   * @example
   * ```ts
   * await bus.publish({
   *   type: "user.created",
   *   data: Buffer.from(JSON.stringify({ id: 1, name: "Alice" })),
   *   metadata: {
   *     contentType: "application/json",
   *     correlationId: "12345"
   *   }
   * });
   * ```
   */
  async publish(event: EventPublish): Promise<boolean> {
    const deadline = Date.now() + this.PUBLISH_RECOVERY_TIMEOUT_MS;
    for (let attempt = 1; ; attempt++) {
      try {
        const channel = await withTimeout(
          this.ensureChannel(),
          Math.max(deadline - Date.now(), 1),
          "Waiting for a healthy channel",
        );
        return channel.publish(this.exchangeName, event.type, event.data, {
          type: event.type,
          appId: `${this.source}@${this.version}+${this.exchangeName}`,
          contentEncoding: event.metadata.contentEncoding,
          timestamp: event.metadata?.timestamp ?? Date.now(),
          persistent: event.metadata?.persistent ?? false,
          contentType: event.metadata.contentType,
          messageId: randomUUID(),
          correlationId: event.metadata.correlationId,
        });
      } catch (error) {
        if (this.isClosed || Date.now() >= deadline) {
          this.logger.error(
            { error, eventType: event.type, attempts: attempt },
            "Failed to publish event",
          );
          return false;
        }
        this.logger.debug(
          { error, eventType: event.type, attempt },
          "Publish waiting for channel recovery",
        );
        await setTimeout(
          Math.min(50 * Math.pow(2, attempt - 1), 1000, Math.max(deadline - Date.now(), 1)),
        );
      }
    }
  }

  /**
   * Closes the channel and optionally the connection.
   * Cancels active consumers and marks connections as intentionally closed to prevent reconnection.
   * @example
   * ```ts
   * await bus.close();
   * ```
   */
  async close(): Promise<void> {
    // Stop the consumer watchdog and any in-progress reconnection loop
    this.isClosed = true;
    this.consumerRequested = false;
    this.stopWatchdog();

    const channel = this.channel;

    // Cancel consumer if active
    if (channel && this.consumerTag && !this.closedChannels.has(channel)) {
      try {
        await channel.cancel(this.consumerTag);
      } catch (error) {
        this.logger.error({ error }, "Error canceling consumer");
      }
    }
    this.clearConsumer();

    // Close channel (marked intentional so it does not trigger a reconnect)
    if (channel) {
      await this.closeChannelQuietly(channel);
      this.channel = undefined;
    }

    // Only close connection if this service owns it
    if (this.connection && this.ownsConnection) {
      try {
        // Mark this connection as intentionally closed
        intentionalCloseMap.set(this.connection, true);
        await this.connection.close();
        this.connection = undefined;
      } catch (error) {
        this.logger.error({ error }, "Error closing connection");
      }
    }
  }
}
