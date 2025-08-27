import { RabbitTransport } from "@redline11111/multi-broker-transport-rabbitmq";
import type { Options } from "amqplib";
import type { RabbitTransportOptions } from "@redline11111/multi-broker-transport-rabbitmq/dist/types";
import { config } from "../config.js";

export function createRabbitTransport(logger?: { info?: any; warn?: any; error?: any; }) {
  const declare: RabbitTransportOptions["declare"] = {
    exchanges: [
      { name: config.rabbit.exchange, type: "topic", options: durable(true) },
    ],
    queues: [
      {
        name: config.rabbit.queue,
        options: queueOptsWithDLQ(config.rabbit.dlq),
        bindTo: [
          { exchange: config.rabbit.exchange, pattern: "order.*" },
          { exchange: config.rabbit.exchange, pattern: "payment.*" },
          { exchange: config.rabbit.exchange, pattern: "order.created" },
          { exchange: config.rabbit.exchange, pattern: "payment.captured" },
        ],
      },
      // DLQ очередь (для 'broker' стратегии)
      {
        name: config.rabbit.dlq,
        options: durable(true),
        bindTo: [],
      }
    ]
  };

  const opts: RabbitTransportOptions = {
    url: config.rabbit.url,
    confirm: { ...config.rabbit.confirm },
    qos: { ...config.rabbit.qos },
    declare,
    // DLQ POLICY — используем брокерскую DLX-механику:
    dlq: {
      strategy: "broker",
      // headerKeys/headerBuilder можно добавить при необходимости
    },
    reconnect: { enabled: true, baseDelayMs: 300, factor: 2, maxDelayMs: 5000 },
    logger,
  };

  return new RabbitTransport(opts);
}

function durable(enabled: boolean): Options.AssertQueue & Options.AssertExchange {
  return { durable: enabled };
}

function queueOptsWithDLQ(dlqName: string): Options.AssertQueue {
  return {
    durable: true,
    arguments: {
      // отправляем dead-letter в дефолтный exchange ("") с routingKey = имя DLQ очереди
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": dlqName
    }
  };
}
