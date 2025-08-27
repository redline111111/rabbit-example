import pino from "pino";
import { v4 as uuidv4 } from "uuid";
import { Broker } from "./broker/index.js";

const log = pino({ level: "info" });

const broker = new Broker();

async function main() {
  await broker.start();

  // Демо: одно сообщение уйдёт в DLQ по нашей «неудачной» бизнес-логике
  await broker.publish("order.created", { orderId: uuidv4(), total: 10 });
  await broker.publish("order.created", { orderId: uuidv4(), total: 13 });
  await broker.publish("order.created", { orderId: uuidv4(), total: 42 });

  const shutdown = async (sig: string) => {
    log.warn({ sig }, "Signal received, shutting down…");
    await broker.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

main().catch(async (e) => {
  log.error(e, "Fatal");
  try { await broker.stop(); } catch {}
  process.exit(1);
});
