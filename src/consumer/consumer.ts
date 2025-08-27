import type { ConsumeMessage } from "amqplib";
import type { MessageEnvelope } from "@redline11111/multi-broker-core";
import { InMemoryInbox } from "../stores.js";
import type { RoutingKeys } from "../types.js";

type Logger = { info?: (...a: any[]) => void; warn?: (...a: any[]) => void; error?: (...a: any[]) => void; };

export class Consumer {
  private stopping = false;

  constructor(
    private transport: {
      consume: (queue: string, handler: (m: ConsumeMessage) => Promise<void>, opts?: any) => Promise<void>;
      ack: (m: ConsumeMessage) => Promise<void>;
      nack: (m: ConsumeMessage, requeue?: boolean) => Promise<void>;
      drain: (opts?: { timeoutMs?: number }) => Promise<void>;
    },
    private queueName: string,
    private handlers: Record<string, (msg: MessageEnvelope) => Promise<void>>,
    private inbox = new InMemoryInbox(),
    private logger: Logger = console
  ) {}

  async start() {
    await this.transport.consume(this.queueName, async (msg) => {
      if (!msg?.content) return;
      let env: MessageEnvelope | undefined;

      try {
        env = JSON.parse(msg.content.toString("utf8")) as MessageEnvelope;
      } catch (e) {
        this.logger.error?.({ err: (e as any)?.message }, "consumer.parse_error");
        await this.transport.nack(msg, false); // в DLQ
        return;
      }

      const routingKey = (msg.fields?.routingKey ?? "") as RoutingKeys;
      const idKey = env.id ?? env.idempotencyKey ?? "";
      if (idKey && this.inbox.isProcessed(idKey)) {
        this.logger.warn?.({ id: idKey }, "consumer.duplicate_ignored");
        await this.transport.ack(msg);
        return;
      }

      try {
        const handler = this.handlers[routingKey];
        if (!handler) {
          this.logger.warn?.({ routingKey }, "consumer.unhandled");
          await this.transport.ack(msg);
          return;
        }
        await handler(env);
        if (idKey) this.inbox.markProcessed(idKey);
        await this.transport.ack(msg);
      } catch (err: any) {
        this.logger.error?.({ routingKey, id: idKey, err: err?.message }, "consumer.handler_error");
        await this.transport.nack(msg, false);
      }
    }, { noAck: false });
  }

  async drain() {
    this.stopping = true;
    await this.transport.drain({ timeoutMs: 5000 });
  }
}
