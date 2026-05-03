import http from 'node:http';
import path from 'node:path';

import express from 'express';
import { Server } from 'socket.io';

import { kafkaClient } from './kafka-client.js';

async function main() {
  const PORT = process.env.PORT ?? 8000;

  const app = express();
  const server = http.createServer(app);
  const io = new Server();

  const kafkaProducer = kafkaClient.producer();
  await kafkaProducer.connect();

  const kafkaConsumer = kafkaClient.consumer({
    groupId: `socket-server-${PORT}`,
  });
  await kafkaConsumer.connect();

  await kafkaConsumer.subscribe({
    topics: ['location-updates'],
    fromBeginning: false, // Don't fetch from beginning for real-time map presence
  });

  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      try {
        const data = JSON.parse(message.value.toString());
        console.log(`KafkaConsumer Data Received:`, data);
        io.emit('server:location:update', data);
      } catch (err) {
        console.error('Failed to parse Kafka message:', err);
      }
      await heartbeat();
    },
  });

  io.attach(server);

  // Authentication middleware using user name
  io.use((socket, next) => {
    const name = socket.handshake.auth.name;
    if (!name || typeof name !== 'string' || name.trim().length === 0) {
      return next(new Error('Invalid name'));
    }
    socket.name = name.trim();
    socket.lastLocation = null;
    next();
  });

  io.on('connection', (socket) => {
    console.log(`[Socket:${socket.id}]: Connected as ${socket.name}`);

    socket.on('client:location:update', async (locationData) => {
      const { latitude, longitude } = locationData;

      // 1. Invalid data handling
      if (typeof latitude !== 'number' || typeof longitude !== 'number') {
        console.warn(`[Socket:${socket.id}]: Invalid location data`);
        return;
      }

      // 2. Duplicate event handling
      if (
        socket.lastLocation &&
        socket.lastLocation.latitude === latitude &&
        socket.lastLocation.longitude === longitude
      ) {
        return; // Skip duplicate updates
      }

      socket.lastLocation = { latitude, longitude };

      console.log(`[Socket:${socket.id}]: Location Update ->`, locationData);

      try {
        await kafkaProducer.send({
          topic: 'location-updates',
          messages: [
            {
              key: socket.id,
              value: JSON.stringify({
                id: socket.id,
                name: socket.name,
                latitude,
                longitude,
                status: 'online',
                timestamp: Date.now()
              }),
            },
          ],
        });
      } catch (err) {
        console.error('Failed to send location update to Kafka:', err);
      }
    });

    // 3. Handle Disconnects
    socket.on('disconnect', async () => {
      console.log(`[Socket:${socket.id}]: Disconnected`);
      try {
        await kafkaProducer.send({
          topic: 'location-updates',
          messages: [
            {
              key: socket.id,
              value: JSON.stringify({
                id: socket.id,
                name: socket.name,
                status: 'offline',
                timestamp: Date.now()
              }),
            },
          ],
        });
      } catch (err) {
        console.error('Failed to send disconnect to Kafka:', err);
      }
    });
  });

  app.use(express.static(path.resolve('./public')));

  app.get('/health', (req, res) => {
    return res.json({ healthy: true });
  });

  server.listen(PORT, () =>
    console.log(`Server running on http://localhost:${PORT}`),
  );
}

main();
