import { createDefaultProducer, ensureTopicsExist, InventoryEvent, kafka, logStep, OrderEvent, TOPICS } from "../kafka";

const consumer = kafka.consumer({ groupId: "inventory-group" });
const producer = createDefaultProducer();

async function startInventoryService(): Promise<void> {
    await ensureTopicsExist();
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.ORDERS, fromBeginning: true });

    console.log(`[InventoryService] Ready on "${TOPICS.ORDERS}" (Group: inventory-group)`);

    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            if (!message.value) {
                return
            }

            const order: OrderEvent = JSON.parse(message.value.toString());
            logStep(
                'InventoryService',
                'LINE 2B: Consumed OrderEvent',
                order.traceId,
                `Partition=${partition} Offset=${message.offset} | Reserving "${order.item}"`
            );

            const inventoryEvent: InventoryEvent = {
                traceId: order.traceId,
                orderId: order.orderId,
                item: order.item,
                status: 'STOCK_RESERVED',
                warehouse: 'BLR-NORTH-01',
                timestamp: new Date().toISOString(),
            };

            const [record] = await producer.send({
                topic: TOPICS.INVENTORY,
                messages: [{ key: order.orderId, value: JSON.stringify(inventoryEvent) }],
            });

            logStep(
                'InventoryService',
                'LINE 3: Emitted InventoryEvent',
                order.traceId,
                `Status=STOCK_RESERVED -> topic="${record?.topicName}" partition=${record?.partition} offset=${record?.baseOffset}`
            );

        }
    })
}

startInventoryService().catch(console.error)