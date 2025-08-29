const { Kafka } = require('kafkajs');

const getKafkaConfig = (clientId) => {
  // Determine broker address based on environment
  let broker;
  
  if (process.env.KAFKA_BROKER) {
    broker = process.env.KAFKA_BROKER;
  } else if (process.env.NODE_ENV === 'docker') {
    broker = 'kafka:9092'; // Docker internal network
  } else {
    broker = 'localhost:9093'; // Local development (using OUTSIDE listener)
  }

  console.log(`Kafka client ${clientId} connecting to broker: ${broker}`);

  return new Kafka({
    clientId,
    brokers: [broker],
    connectionTimeout: 10000,
    authenticationTimeout: 10000,
    retry: {
      initialRetryTime: 300,
      retries: 10,
      maxRetryTime: 30000,
      factor: 0.2,
      multiplier: 1.5
    },
    logLevel: 2 // 0: NOTHING, 1: ERROR, 2: WARN, 4: INFO, 5: DEBUG
  });
};

module.exports = { getKafkaConfig };