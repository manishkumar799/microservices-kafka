const express = require('express');
const { connectProducer, sendOrderEvent } = require('./kafka-producer');

const app = express();
const PORT = 3001;

app.use(express.json());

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
connectWithRetry(connectProducer, 'Kafka Producer');

app.post('/orders', async (req, res) => {
  try {
    const { userId, productId, quantity, totalAmount } = req.body;
    
    const order = {
      id: Math.random().toString(36).substr(2, 9),
      userId,
      productId,
      quantity,
      totalAmount,
      status: 'created',
      createdAt: new Date().toISOString()
    };

    const success = await sendOrderEvent(order);

    if (success) {
      res.status(201).json({
        message: 'Order created and event sent successfully',
        order
      });
    } else {
      res.status(500).json({ error: 'Failed to send order event' });
    }
  } catch (error) {
    res.status(500).json({ error: 'Failed to create order' });
  }
});

app.get('/health', (req, res) => {
  res.json({ status: 'OK', service: 'Order Service' });
});

app.listen(PORT, () => {
  console.log(`🚀 Order service running on port ${PORT}`);
});