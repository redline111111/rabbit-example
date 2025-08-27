import pino from "pino";
import { v4 as uuidv4 } from "uuid";
import type { RoutingKeys, Payloads } from "../types.js";
import { InMemoryOutbox } from "../stores.js";
import { createRabbitTransport } from "../transport/rabbit.js";
import { Publisher } from "../publisher/publisher.js";
import { Consumer } from "../consumer/consumer.js";
import { buildHandlers } from "../consumer/handlers.js";
import { config } from "../config.js";

export class Broker {
  private readonly logger = pino({ level: "info", transport: { target: "pino-pretty" } });
  private readonly transport = createRabbitTransport(this.logger);
  private readonly outbox = new InMemoryOutbox();

  private readonly publisher = new Publisher(this.transport, this.outbox, this.logger);
  private consumer!: Consumer;
  private stopSignal = false;

  async start() {
    await this.transport.connect();

    // Handlers, могут публиковать «дочерние» события через Outbox
    const handlers = buildHandlers(<K extends RoutingKeys>(rk: K, p: Payloads[K]) => {
      this.publisher.enqueue(rk, p);
    });

    this.consumer = new Consumer(
      this.transport,
      config.rabbit.queue,
      handlers,
      undefined,
      this.logger
    );

    await this.consumer.start();

    // Outbox flusher
    this.publisher.startFlusher(() => this.stopSignal);

    this.logger.info("Broker started");
  }

  async stop() {
    this.stopSignal = true;
    this.logger.info("Draining consumer & transport...");
    await this.consumer.drain();
    await this.transport.close();
    this.logger.info("Broker stopped");
  }

  // Публичный API
  async publish<K extends RoutingKeys>(routingKey: K, payload: Payloads[K]) {
    this.publisher.enqueue(routingKey, payload, { messageId: uuidv4() });
  }
}
