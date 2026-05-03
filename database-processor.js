import { kafkaClient } from './kafka-client.js';

async function init() {
  const kafkaConsumer = kafkaClient.consumer({
    groupId: `database-processor`,
  });
  await kafkaConsumer.connect();

  await kafkaConsumer.subscribe({
    topics: ['location-updates'],
    fromBeginning: false, // In production this would be true to build history, false for now to avoid spam
  });

  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      try {
        const data = JSON.parse(message.value.toString());
        
        if (data.status === 'offline') {
          console.log(`[DB Sim] Logging end of session for user: ${data.name} (ID: ${data.id})`);
        } else if (data.status === 'online') {
          console.log(`[DB Sim] Inserting Location -> User: ${data.name}, Lat: ${data.latitude}, Lng: ${data.longitude}`);
        }
      } catch (err) {
        console.error('[DB Sim] Error parsing event data', err);
      }
      
      await heartbeat();
    },
  });
}

init();
