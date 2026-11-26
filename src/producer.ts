import { kafka, TOPICS, OrderEvent, createDefaultProducer, ensureTopicsExist, logStep } from "./kafka";

const producer = createDefaultProducer();

async function publishOrder(): Promise<void> {
    await ensureTopicsExist();
    await producer.connect();

    const orderId = `ORD-${Math.floor(1000 + Math.random() * 9000)}`;
    const traceId = `TRC-${Date.now().toString().slice(-5)}`;

    const order: OrderEvent = {
        traceId,
        orderId,
        item: 'Mechanical Keyboard',
        amount: 4500,
        status: 'ORDER_CREATED',
        timestamp: new Date().toISOString(),
    };
    logStep('OrderService', 'LINE 1: Publishing OrderEvent', traceId, `Order=${orderId} to "${TOPICS.ORDERS}"`);
    const [record] = await producer.send({
        topic: TOPICS.ORDERS,
        messages: [{ key: order.orderId, value: JSON.stringify(order) }],
    });
    logStep(
        'OrderService',
        'LINE 1 CONFIRMED',
        traceId,
        `Stored in topic="${record?.topicName}" partition=${record?.partition} offset=${record?.baseOffset}`
    );
    await producer.disconnect();
}

publishOrder().catch(console.error)