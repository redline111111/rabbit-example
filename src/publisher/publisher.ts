import { v4 as uuidv4 } from "uuid";
import type { MessageEnvelope } from "@redline11111/multi-broker-core";
import type { RoutingKeys, Payloads } from "../types.js";
import { InMemoryOutbox } from "../stores.js";
import { config } from "../config.js";

type Logger = { info?: (...a: any[]) => void; warn?: (...a: any[]) => void; error?: (...a: any[]) => void; };

export class Publisher {
  constructor(
    private transport: {
      publish: (target: { exchange?: string; routingKey?: string }, payload: Buffer, options?: any) => Promise<void>;
    },
    private outbox: InMemoryOutbox,
    private logger: Logger = console
  ) {}

  enqueue<K extends RoutingKeys>(routingKey: K, payload: Payloads[K], headers: Record<string, string> = {}) {
    const id = headers["messageId"] ?? uuidv4();
    const correlationId = headers["correlationId"] ?? id;
    this.outbox.put(routingKey, payload, { ...headers, messageId: id, correlationId });
  }

  startFlusher(stopSignal: () => boolean) {
    const loop = async () => {
      if (stopSignal()) return;
      const due = this.outbox.due();
      for (const rec of due) {
        const id = rec.headers.messageId ?? uuidv4();
        const correlationId = rec.headers.correlationId ?? id;

        const envelope: MessageEnvelope = {
          id,
          timestamp: Date.now(),
          correlationId,
          source: config.app.serviceName,
          idempotencyKey: id,
          payload: rec.payload,
          headers: { contentType: "application/json", producedBy: config.app.serviceName, ...rec.headers }
        };

        const attempt = rec.attempts + 1;
        const startedAt = Date.now();
        try {
          const buf = Buffer.from(JSON.stringify(envelope));
          await this.transport.publish({ exchange: config.rabbit.exchange, routingKey: rec.routingKey }, buf, {
            contentType: "application/json",
            headers: envelope.headers,
            persistent: true
          });
          const dur = Date.now() - startedAt;
          this.logger.info?.({ routingKey: rec.routingKey, id, attempt, dur }, "publish.confirm.ok");
          this.outbox.delete(rec.id);
        } catch (err: any) {
          const dur = Date.now() - startedAt;
          this.logger.warn?.({ routingKey: rec.routingKey, id, attempt, dur, err: err?.message }, "publish.confirm.retry");
          const delay = backoff(config.app.publishRetry.baseDelayMs, attempt);
          if (attempt >= config.app.publishRetry.attempts) {
            this.logger.error?.({ routingKey: rec.routingKey, id, err }, "publish.confirm.failed");
            this.outbox.delete(rec.id);
          } else {
            this.outbox.reschedule(rec.id, delay);
          }
        }
      }
      setTimeout(loop, 200);
    };
    loop();
  }
}

function backoff(base: number, n: number) {
  const max = base * Math.pow(2, n - 1);
  return Math.floor(Math.random() * max);
}
