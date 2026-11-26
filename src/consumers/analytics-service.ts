import { ensureTopicsExist, kafka, logStep, TOPICS } from "../kafka";

const consumer = kafka.consumer({ groupId: 'analytics-group' });

const TOPIC_TO_LINE: Record<string, string> = {
    [TOPICS.ORDERS]: 'LINE 2C (Order Created)',
    [TOPICS.INVENTORY]: 'LINE 4B (Stock Reserved)',
    [TOPICS.PAYMENTS]: 'LINE 5B (Payment Settled)',
};

async function startAnalysticsService(): Promise<void> {
    await ensureTopicsExist();
    await consumer.connect();
    await consumer.subscribe({ topic: /-events$/, fromBeginning: false });

    console.log('[AnalyticsService] Ready on all "*-events" topics (Group: analytics-group)');

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            if (!message.value) return;

            const payload = JSON.parse(message.value.toString());
            const lineLabel = TOPIC_TO_LINE[topic] ?? topic;
            logStep(
                'AnalyticsService',
                lineLabel,
                payload.traceId ?? 'LEGACY',
                `Topic="${topic}" P${partition} Offset=${message.offset} | Order=${payload.orderId} Status=${payload.status}`
            );

        }
    })
}

startAnalysticsService().catch(console.error)