import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["127.0.0.1:9094"],
});

// NEW groupId so we read everything fresh
const consumer = kafka.consumer({ groupId: "analytic-service-v5" });

const run = async () => {
  try {
    await consumer.connect();
    console.log("✅ Analytics consumer connected");

    // subscribe to ALL THREE topics
    await consumer.subscribe({ topic: "payment-successful", fromBeginning: false});
    await consumer.subscribe({ topic: "order-successful", fromBeginning: false });
    await consumer.subscribe({ topic: "email-successful", fromBeginning: false });

    console.log("✅ Subscribed to payment, order, and email topics");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const rawValue = message.value.toString();
        console.log("📩 Analytic got message from topic:", topic);

        switch (topic) {
          case "payment-successful": {
            const { userId, cart } = JSON.parse(rawValue);
            const total = cart
              .reduce((acc, item) => acc + item.price, 0)
              .toFixed(2);
            console.log(
              `Analytic consumer: User ${userId} made a payment of $${total}`
            );
            break;
          }

          case "order-successful": {
            const { userId, orderId } = JSON.parse(rawValue);
            console.log(
              `Analytic consumer: User ${userId} created an order with order Id ${orderId}`
            );
            break;
          }

          case "email-successful": {
            const { userId, email } = JSON.parse(rawValue); // matches email-service payload
            console.log(
              `Analytic consumer: User ${userId} sent an email with email Id ${email}`
            );
            break;
          }

          default:
            console.log("⚠️ Analytic got message from unknown topic:", topic);
            break;
        }
      },
    });
  } catch (err) {
    console.error("❌ Analytics consumer error:", err);
  }
};

run();
