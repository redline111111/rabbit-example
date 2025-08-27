import type { MessageEnvelope } from "@redline11111/multi-broker-core";
import type { Payloads, RoutingKeys } from "../types.js";

export type Handler = (msg: MessageEnvelope) => Promise<void>;

export function buildHandlers(publish: <K extends RoutingKeys>(rk: K, p: Payloads[K]) => Promise<void> | void) {
  return {
    "order.created": async (msg: MessageEnvelope) => {
      const payload = msg.payload as Payloads["order.created"];
      if (payload.total === 13) {
        throw new Error("Unlucky total → simulate handler failure");
      }
      // side-effect, then chain next event
      await publish("payment.captured", { orderId: payload.orderId, amount: payload.total });
    },
    "payment.captured": async (msg: MessageEnvelope) => {
      const payload = msg.payload as Payloads["payment.captured"];
      // no-op demo
      void payload;
    }
  } satisfies Record<RoutingKeys, Handler>;
}
