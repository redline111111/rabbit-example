export type RoutingKeys = "order.created" | "payment.captured";

export type Payloads = {
  "order.created": { orderId: string; total: number };
  "payment.captured": { orderId: string; amount: number };
};
