import { Kafka } from "kafkajs";
const kafka = new Kafka({
    clientId: "order-service",
    brokers: ["127.0.0.1:9094"]
})

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order-service-v3" });

const run = async () => {
    try{
        await producer.connect();
        console.log("✅ Order producer connected");
        await consumer.connect();
        console.log("✅ Order consumer connected");
        await consumer.subscribe({
             topic: "payment-successful",
              fromBeginning: false 
        })
        console.log("✅ Subscribed to payment-successful");

        await consumer.run({
            eachMessage: async({topic, partition, message})=>{
                const value = message.value.toString()
                const {userId, cart} = JSON.parse(value)
                
               //todo: Create order on db
               const dummyOrderId = "1234"
                console.log(`Order service: Created order ${dummyOrderId} for user ${userId}`);

               await producer.send(
                {
                    topic: "order-successful",
                    messages: [
                        { value: JSON.stringify({userId, orderId: dummyOrderId}) }
                    ]
                }
               )
            }
        })
        

    }catch(err){
        console.log(err);
    }
}

run();