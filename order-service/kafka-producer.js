const { getKafkaConfig } = require('./../kafka-config');

const kafka = getKafkaConfig('order-service');
const producer = kafka.producer();

const connectProducer = async () => {
  try {
    await producer.connect();
    console.log('✅ Kafka Producer connected successfully');
    
    // Create topic if it doesn't exist
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({
      topics: [{
        topic: 'order-events',
        numPartitions: 1,
        replicationFactor: 1
      }]
    });
    await admin.disconnect();
    
  } catch (error) {
    console.error('❌ Failed to connect Kafka Producer:', error.message);
    throw error;
  }
};

const disconnectProducer = async () => {
  try {
    await producer.disconnect();
    console.log('Kafka Producer disconnected');
  } catch (error) {
    console.error('Error disconnecting producer:', error);
  }
};

const sendOrderEvent = async (order) => {
  try {
    await producer.send({
      topic: 'order-events',
      messages: [
        {
          key: order.id,
          value: JSON.stringify({
            type: 'ORDER_CREATED',
            data: order,
            timestamp: new Date().toISOString()
          })
        }
      ]
    });
    console.log('📤 Order event sent:', order.id);
    return true;
  } catch (error) {
    console.error('❌ Error sending event:', error.message);
    return false;
  }
};

// Handle graceful shutdown
process.on('SIGINT', disconnectProducer);
process.on('SIGTERM', disconnectProducer);

module.exports = { connectProducer, sendOrderEvent, disconnectProducer };