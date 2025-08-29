const { getKafkaConfig } = require('./../kafka-config');

const kafka = getKafkaConfig('notification-service');
const consumer = kafka.consumer({ 
  groupId: 'notification-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  maxBytesPerPartition: 1048576
});

const connectConsumer = async () => {
  try {
    await consumer.connect();
    console.log('✅ Kafka Consumer connected successfully');
    
    await consumer.subscribe({ 
      topic: 'order-events', 
      fromBeginning: true 
    });
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const event = JSON.parse(message.value.toString());
          console.log(`📨 Received event from partition ${partition}:`, event.type);
          
          switch (event.type) {
            case 'ORDER_CREATED':
              await handleOrderCreated(event.data);
              break;
            default:
              console.log('⚠️ Unknown event type:', event.type);
          }
        } catch (error) {
          console.error('❌ Error processing message:', error.message);
        }
      }
    });
    
    console.log('🎯 Consumer subscribed to order-events topic');
    
  } catch (error) {
    console.error('❌ Failed to connect Kafka Consumer:', error.message);
    throw error;
  }
};

const disconnectConsumer = async () => {
  try {
    await consumer.disconnect();
    console.log('Kafka Consumer disconnected');
  } catch (error) {
    console.error('Error disconnecting consumer:', error);
  }
};

const handleOrderCreated = async (order) => {
  console.log('📧 Sending notification for order:', order.id);
  console.log('💳 Order details:', {
    userId: order.userId,
    total: order.totalAmount,
    product: order.productId,
    status: order.status
  });
  
  // Simulate some processing time
  await new Promise(resolve => setTimeout(resolve, 1000));
  console.log('✅ Notification sent successfully for order:', order.id);
};

// Handle graceful shutdown
process.on('SIGINT', disconnectConsumer);
process.on('SIGTERM', disconnectConsumer);

module.exports = { connectConsumer, disconnectConsumer };