export const config = {
  rabbit: {
    url: process.env.RABBIT_URL ?? "amqp://guest:guest@localhost:5672",
    exchange: "demo.exchange",
    queue: "orders-service.q",
    dlq: "orders-service.q.dlq",
    confirm: {
      enabled: true,
      waitTimeoutMs: 5000,
      autoRepublish: true, // транспорт сам перепошлёт при nack/timeout
      batchSize: 100,
      flushIntervalMs: 200
    },
    qos: { prefetch: 16, global: false }
  },
  app: {
    serviceName: "orders-service",
    publishRetry: { attempts: 5, baseDelayMs: 200 }, // наш бэкофф поверх транспорта (на случай жёстких ошибок)
  }
} as const;
