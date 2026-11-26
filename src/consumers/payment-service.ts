import { createDefaultProducer, ensureTopicsExist, InventoryEvent, kafka, logStep, PaymentEvent, TOPICS } from "../kafka";

const consumer = kafka.consumer({ groupId: 'payment-group' });
const producer = createDefaultProducer();

async function startPaymentService(): Promise<void> {
    await ensureTopicsExist();
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: true });

    console.log(`[PaymentService] Ready on "${TOPICS.INVENTORY}" (Group: payment-group)`);

    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            if (!message.value) {
                return
            }
            const inventory: InventoryEvent = JSON.parse(message.value.toString())

            logStep(
                'PaymentService',
                'LINE 4A: Consumed InventoryEvent',
                inventory.traceId,
                `Partition=${partition} Offset=${message.offset} | Status=${inventory.status}`
            );

            if (inventory.status !== "STOCK_RESERVED") return;

            const paymentEvent: PaymentEvent = {
                traceId: inventory.traceId,
                orderId: inventory.orderId,
                transactionId: `TXN-${Math.floor(100000 + Math.random() * 900000)}`,
                amount: 4500,
                status: 'PAYMENT_SUCCEEDED',
                timestamp: new Date().toISOString(),
            };

            const [record] = await producer.send({
                topic: TOPICS.PAYMENTS,
                messages: [{ key: inventory.orderId, value: JSON.stringify(paymentEvent) }],
            });

            logStep(
                'PaymentService',
                'LINE 5A: Emitted PaymentEvent',
                inventory.traceId,
                `Txn=${paymentEvent.transactionId} -> topic="${record?.topicName}" partition=${record?.partition} offset=${record?.baseOffset}`
            );
        }
    })
}

startPaymentService().catch(console.error);