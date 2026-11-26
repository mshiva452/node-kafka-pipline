import { kafka, TOPICS, OrderEvent, logStep } from "../kafka";

const consumer = kafka.consumer({ groupId: 'notification-group' });

async function startNotificationService(): Promise<void> {
    await consumer.connect();

    await consumer.subscribe({
        topic: TOPICS.ORDERS, fromBeginning: true
    });

    console.log(`[NotificationService] Ready on "${TOPICS.ORDERS}" (Group: notification-group)`);

    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            if (!message.value) {
                return
            }

            const order: OrderEvent = JSON.parse(message.value.toString());

            logStep(
                'NotificationService',
                'LINE 2A: Consumed OrderEvent',
                order.traceId,
                `Partition=${partition} Offset=${message.offset} | Sending email for ${order.orderId}`
            );

        }
    })
}

const shutdown = async (): Promise<void> => {
    await consumer.disconnect();
    process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown)

startNotificationService().catch(console.error);