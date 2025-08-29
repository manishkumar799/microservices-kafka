const express = require('express');
const { connectConsumer } = require('./kafka-consumer');

const app = express();
const PORT = 3002;

// Connect to Kafka with retry
const connectWithRetry = async (fn, service, maxRetries = 10) => {
  let retries = 0;
  while (retries < maxRetries) {
    try {
      await fn();
      return;
    } catch (error) {
      retries++;
      console.log(`${service} connection attempt ${retries}/${maxRetries}`);
      if (retries === maxRetries) {
        console.error(`Failed to connect ${service} after ${maxRetries} attempts`);
        process.exit(1);
      }
      await new Promise(resolve => setTimeout(resolve, 5000));
    }
  }
};

// Initialize
connectWithRetry(connectConsumer, 'Kafka Consumer');

app.get('/health', (req, res) => {
  res.json({ 
    status: 'OK', 
    service: 'Notification Service',
    message: 'Listening for order events...'
  });
});

app.listen(PORT, () => {
  console.log(`🔔 Notification service running on port ${PORT}`);
});