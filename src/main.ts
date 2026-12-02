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
   * @param consumerCheckIntervalMs - Consumer watchdog interval in milliseconds. When greater than 0, the bus periodically checks that the queue still has a consumer and re-registers it if it was lost. Defaults to 0 (disabled).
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
    consumerCheckIntervalMs: number = 0,
  ) {
    this.MAX_RETRIES = maxRetries;
    this.RETRY_DELAY = retryDelay;
    this.MAX_CONNECTION_RETRIES = maxConnectionRetries;
    this.INITIAL_RECONNECT_DELAY = initialReconnectDelay;
    this.MAX_RECONNECT_DELAY = 60000;
    this.CONNECT_TIMEOUT = 30000;
    this.HEARTBEAT = heartbeat;
    this.CONSUMER_CHECK_INTERVAL_MS = consumerCheckIntervalMs;
    this.PREFETCH = prefetch;
    this.deadLetterExchange = `${this.queueName}.dlx`;
    this.retryExchange = `${this.queueName}.retry`;
    this.subscribers = new Map();
    this.logger = logger ?? pino({ level: "silent" });
    this.isReconnecting = false;
    this.isCheckingConsumer = false;
    this.isClosed = false;
    this.ownsConnection = false;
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
    this.connection = connection;
    this.ownsConnection = ownsConnection;
    this.connectionProvider = connectionProvider;
    this.isClosed = false;
    if (rabbitmqUrl) {
      this.rabbitmqUrl = rabbitmqUrl;
    }
    if (!this.connection) {
      throw new Error("Cannot connect");
    }
    const conn = this.connection;
    this.channel = await conn.createChannel();

    // Setup channel event handlers for all services
    this.setupChannelHandlers(this.channel);

    // Setup main exchange
    await this.assertTopology(this.channel);

    // Setup queue
    await this.createQueue();

    // Only setup connection event handlers if this service owns the connection
    if (this.ownsConnection) {
      // Handle connection errors
      conn.on("error", async (err: unknown) => {
        this.logger.error({ err }, "RabbitMQ connection error");
        const isIntentional = intentionalCloseMap.get(conn);
        if (!isIntentional) {
          await this.handleConnectionReconnect();
        }
      });

      conn.on("close", async () => {
        const isIntentional = intentionalCloseMap.get(conn);
        if (isIntentional) {
          this.logger.info("RabbitMQ connection closed intentionally");
        } else {
          this.logger.warn("RabbitMQ connection closed unexpectedly");
          await this.handleConnectionReconnect();
        }
      });
    }
  }

  private isConnectionAlive(connection: ChannelModel): boolean {
    try {
      if (!connection) return false;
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
   * Registers the channel event handlers that drive reconnection.
   * The channel instance is captured in the closure so the intentional-close
   * map is always checked against the channel that emitted the event.
   */
  private setupChannelHandlers(channel: Channel): void {
    channel.on("error", async (err: unknown) => {
      this.logger.error({ err }, "RabbitMQ channel error");
      const isIntentional = intentionalChannelCloseMap.get(channel);
      if (!isIntentional) {
        await this.handleChannelReconnect();
      }
    });

    channel.on("close", async () => {
      const isIntentional = intentionalChannelCloseMap.get(channel);
      if (isIntentional) {
        this.logger.info("RabbitMQ channel closed intentionally");
      } else {
        this.logger.warn("RabbitMQ channel closed unexpectedly");
        this.consumerTag = undefined;
        await this.handleChannelReconnect();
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

  private async ensureChannel(): Promise<Channel> {
    // If channel is healthy, return it
    if (this.channel && this.isChannelHealthy(this.channel)) {
      return this.channel;
    }

    this.logger.warn("Channel is not healthy, attempting to recreate...");

    // Try to get a fresh connection if provider is available
    if (this.connectionProvider) {
      try {
        this.connection = await this.connectionProvider();
      } catch (error) {
        this.logger.error({ error }, "Failed to get connection from provider");
      }
    }

    // Check if connection is alive
    if (!this.connection || !this.isConnectionAlive(this.connection)) {
      throw new Error("No healthy connection available");
    }

    const conn = this.connection;

    // Create a new channel
    this.channel = await conn.createChannel();

    // Re-setup channel event handlers
    this.setupChannelHandlers(this.channel);

    // Re-setup exchanges and queues
    await this.assertTopology(this.channel);

    // Create queues using the new channel
    await this.createQueueInternal(this.channel);

    // Restart the consumer if it was active on the previous channel
    if (this.subscribers.size > 0 && this.consumerTag) {
      this.logger.info("Restarting consumer after channel recreation");
      this.consumerTag = undefined;
      await this.consume();
    }

    this.logger.info("Channel recreated successfully");
    return this.channel;
  }

  private async handleChannelReconnect(): Promise<void> {
    if (this.isReconnecting) {
      this.logger.info("Channel reconnection already in progress, skipping");
      return;
    }

    this.isReconnecting = true;
    try {
      // Retry indefinitely: a permanently dead consumer is worse than
      // retrying forever, so there is no "giving up" anymore.
      for (let attempt = 1; ; attempt++) {
        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping channel reconnection");
          return;
        }
        const delay = this.reconnectDelay(attempt);
        this.logger.info(
          `Attempting to reconnect channel (attempt ${attempt}) in ${delay}ms`,
        );

        await setTimeout(delay);

        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping channel reconnection");
          return;
        }

        try {
          // First, try to get a fresh connection if provider is available
          if (this.connectionProvider) {
            this.logger.info("Getting fresh connection from provider...");
            this.connection = await this.connectionProvider();
          } else if (!this.isConnectionAlive(this.connection as ChannelModel)) {
            // Without a provider, fall back to reconnecting directly
            if (this.rabbitmqUrl) {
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
          }

          // Check if connection is still alive
          if (!this.connection || !this.isConnectionAlive(this.connection)) {
            if (!this.connectionProvider && !this.rabbitmqUrl) {
              this.logger.error(
                "No recovery path available (no connectionProvider and no rabbitmqUrl). Stopping channel reconnection.",
              );
              return;
            }
            throw new Error("Connection is not available or destroyed");
          }

          this.logger.info("Creating new channel...");
          this.channel = await this.connection.createChannel();

          // Re-setup channel event handlers
          this.setupChannelHandlers(this.channel);

          // Re-setup exchanges and queues
          await this.assertTopology(this.channel);
          await this.createQueue();

          // Restart consumer if there are subscribers
          if (this.subscribers.size > 0) {
            this.logger.info("Restarting consumer after channel reconnection");
            await this.consume();
          }

          this.logger.info("Successfully reconnected channel");
          return;
        } catch (error) {
          this.logger.error({ error }, "Failed to reconnect channel");
        }
      }
    } finally {
      this.isReconnecting = false;
    }
  }

  private async handleConnectionReconnect(): Promise<void> {
    if (this.isReconnecting) {
      this.logger.info("Connection reconnection already in progress, skipping");
      return;
    }

    if (!this.rabbitmqUrl && !this.connectionProvider) {
      this.logger.error(
        "No rabbitmqUrl or connectionProvider available for reconnection. Stopping connection reconnection.",
      );
      return;
    }

    this.isReconnecting = true;
    try {
      // Retry indefinitely: a permanently dead consumer is worse than
      // retrying forever, so there is no "giving up" anymore.
      for (let attempt = 1; ; attempt++) {
        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping connection reconnection");
          return;
        }
        const delay = this.reconnectDelay(attempt);
        this.logger.info(
          `Attempting to reconnect connection (attempt ${attempt}) in ${delay}ms`,
        );

        await setTimeout(delay);

        if (this.isClosed) {
          this.logger.info("Bus is closed, stopping connection reconnection");
          return;
        }

        try {
          let newConnection: ChannelModel | undefined;
          if (this.connectionProvider) {
            newConnection = await this.connectionProvider();
          } else {
            if (!this.rabbitmqUrl) {
              throw new Error("No RabbitMQ URL available for reconnection");
            }

            this.logger.info("Creating new RabbitMQ connection...");
            newConnection = await rabbitmqConnect(
              rabbitmqUrlWithHeartbeat(this.rabbitmqUrl, this.HEARTBEAT),
              {
                timeout: this.CONNECT_TIMEOUT,
              },
            );
          }

          if (!newConnection || !this.isConnectionAlive(newConnection)) {
            throw new Error("Connection is not available or destroyed");
          }

          this.logger.info("Reconnecting to RabbitMQ...");
          await this.connect(
            newConnection,
            this.rabbitmqUrl,
            this.ownsConnection,
            this.connectionProvider,
          );

          // Restart consumer if there are subscribers
          if (this.subscribers.size > 0) {
            this.logger.info("Restarting consumer after reconnection");
            await this.consume();
          }

          this.logger.info("Successfully reconnected to RabbitMQ");
          return;
        } catch (error) {
          this.logger.error({ error }, "Failed to reconnect to RabbitMQ");
        }
      }
    } finally {
      this.isReconnecting = false;
    }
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

  private async createQueue(): Promise<void> {
    if (!this.channel) throw new Error("Channel not initialized");
    await this.createQueueInternal(this.channel);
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
      this.isConnectionAlive(this.connection as ChannelModel) &&
      this.isChannelHealthy(this.channel)
    );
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
   * Periodic safety net: if the queue has no consumer attached (for example,
   * the consumer was lost while the channel was recreated by publish()),
   * re-register it.
   */
  private async checkConsumerAlive(): Promise<void> {
    if (this.isCheckingConsumer) {
      return;
    }
    this.isCheckingConsumer = true;
    try {
      if (this.subscribers.size === 0) {
        return;
      }
      const channel = await this.ensureChannel();
      const queueInfo = await channel.checkQueue(this.queueName);
      if (queueInfo.consumerCount === 0) {
        this.logger.warn(
          "Watchdog detected a queue without consumers, restarting consumer",
        );
        this.consumerTag = undefined;
        await this.consume();
      }
    } catch (error) {
      this.logger.error({ error }, "Watchdog consumer check failed");
    } finally {
      this.isCheckingConsumer = false;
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
    // Ensure we have a healthy channel before consuming
    const channel = await this.ensureChannel();
    channel.prefetch(this.PREFETCH);

    const result = await channel.consume(
      this.queueName,
      async (msg: Message | null) => {
        if (!msg) return;

        this.logger.info(
          msg.properties,
          `Received message of type ${msg.properties.contentType}`,
        );

        try {
          const retryCount = (msg.properties.headers?.["x-retry-count"] ||
            0) as number;

          // Get all handlers for this message type
          const handlers = this.subscribers.values();

          // Execute all handlers
          this.logger.info(
            msg.properties,
            `Received message of type ${msg.properties.contentType}`,
          );
          const results = await Promise.allSettled(
            Array.from(handlers).map((handler) =>
              handler(msg.content, msg.properties),
            ),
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
              this.channel?.nack(msg, false, false);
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

              this.channel?.publish(this.retryExchange, "", msg.content, {
                ...msg.properties,
                headers,
              });
              this.channel?.ack(msg);
            }
          } else {
            this.logger.info(msg.properties, "Message success delivey");
            this.channel?.ack(msg);
          }
        } catch (error) {
          this.logger.error(
            { error, propreties: msg.properties },
            `Error processing message`,
          );
          // On unexpected errors, send directly to DLQ
          this.channel?.nack(msg, false, false);
        }
      },
    );

    this.consumerTag = result.consumerTag;
    this.startWatchdog();
  }

  /**
   * Publishes an event to the exchange.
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
    try {
      // Ensure we have a healthy channel before publishing
      const channel = await this.ensureChannel();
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
      this.logger.error(
        { error, eventType: event.type },
        "Failed to publish event",
      );
      return false;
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
    this.stopWatchdog();

    // Cancel consumer if active
    if (this.channel && this.consumerTag) {
      try {
        await this.channel.cancel(this.consumerTag);
        this.consumerTag = undefined;
      } catch (error) {
        this.logger.error({ error }, "Error canceling consumer");
      }
    }

    // Close channel
    if (this.channel) {
      try {
        // Mark this channel as intentionally closed
        intentionalChannelCloseMap.set(this.channel, true);
        await this.channel.close();
        this.channel = undefined;
      } catch (error) {
        this.logger.error({ error }, "Error closing channel");
      }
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
