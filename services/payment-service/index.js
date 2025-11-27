import express from "express"
import cors from "cors"

import {Kafka} from "kafkajs"

//You’re creating an Express app so other apps (frontend or other services) can call it over HTTP.

//This is your “API gateway” into Kafka.

const app = express();

// ADD LOGGER HERE (Step 2)
app.use((req, res, next) => {
  console.log("INCOMING:", req.method, req.url);
  next();
});

app.use(cors({
  origin: "http://localhost:3000",
}));

//This allows your frontend (probably React on port 3000) to call this API.

//Without this, browser requests would get blocked.

app.use(express.json());
//Lets you read req.body from POST requests.



const kafka = new Kafka({
    clientId: "payment-service",
    brokers: ["127.0.0.1:9094"]
})
//This connects this service to Kafka.

const producer = kafka.producer();
//This service will send messages

const connectToKafka = async ()=>{
    try{
        await producer.connect();
        console.log("Producer Connected!");
    }catch(err){
        console.error("Error connecting to Kafka:", err);
    }
}
//This runs once at service start.

//So the service lifecycle is:

//start server → connect to Kafka → ready to publish events

app.post("/payment-service", async (req, res) => {
  try {
    const { cart } = req.body;
    const userId = "123";

    console.log("API endpoint hit for payment", { userId, cartLength: cart?.length });

    const result = await producer.send({
      topic: "payment-successful",
      messages: [{ value: JSON.stringify({ userId, cart }) }],
    });

    console.log("✅ Produced to Kafka:", result);

    return res.status(200).send("Payment Successful");
  } catch (err) {
    console.error("❌ Failed to produce:", err);
    return res.status(500).send("Kafka produce failed");
  }
});


app.use((err, req, res, next)=>{
    res.status(err.status || 500).send(err.message)
})

app.listen(8000, () => {
    connectToKafka();
    console.log("Payment Service is running on port 8000");
})