import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: "email-service",
    brokers: ["127.0.0.1:9094"]
})

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "email-service-v3" });

const run = async () => {
    try{
        await producer.connect();
        console.log("✅ Order producer connected");
        await consumer.connect();
        console.log("✅ Analytics consumer connected");
        await consumer.subscribe({
             topic: "order-successful",
              fromBeginning: false 
        })
        console.log("✅ Subscribed to payment-successful");

        await consumer.run({
            eachMessage: async({topic, partition, message})=>{
                const value = message.value.toString()
                const {userId, orderId} = JSON.parse(value)
                
               //todo: Send email to user
               const dummyEmailId = "12344535"
               console.log(`Email service: Sent email to user ${userId} for order ${orderId}`);

               await producer.send(
                {
                    topic: "email-successful",
                    messages: [
                        { value: JSON.stringify({userId, email: dummyEmailId}) }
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