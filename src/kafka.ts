import { Kafka, logLevel, Partitioners } from "kafkajs";

export const TOPICS = {
  ORDERS: "order-events",
  INVENTORY: 'inventory-events',
  PAYMENTS: 'payment-events'
} as const

export interface OrderEvent {
  traceId: string;
  orderId: string;
  item: string;
  amount: number;
  status: "ORDER_CREATED" | "ORDER_PAID" | 'ORDER_SHIPPED',
  timestamp: string;
}

export interface InventoryEvent {
  traceId: string;
  orderId: string;
  item: string;
  status: "STOCK_RESERVED" | "OUT_OF_STOCK";
  warehouse: string;
  timestamp: string;
}

export interface PaymentEvent {
  traceId: string;
  orderId: string;
  transactionId: string;
  amount: number;
  status: "PAYMENT_SUCCEEDED" | "PAYMENT_FAILED";
  timestamp: string
}

export const kafka = new Kafka({
  clientId: 'order-event-stream',
  brokers: ["localhost:9092"],
  logLevel: logLevel.WARN
})

export async function ensureTopicsExist(): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();

  const existingTopics = await admin.listTopics();
  const topicsToCreate = Object.values(TOPICS)
    .filter((topic) => !existingTopics.includes(topic))
    .map((topic) => ({
      topic,
      numPartitions: 3,
      replicationFactor: 1,
    }));

  if (topicsToCreate.length > 0) {
    await admin.createTopics({
      waitForLeaders: true,
      topics: topicsToCreate,
    });
  }

  await admin.disconnect();
}

export const createDefaultProducer = () =>
  kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });

// Structured step logger to trace exact execution lines across services
export function logStep(service: string, step: string, traceId: string, details: string): void {
  const time = new Date().toISOString()?.split('T')[1]?.replace('Z', '');
  console.log(`[${time}] [${service}] [${traceId}] ${step} -> ${details}`);
}