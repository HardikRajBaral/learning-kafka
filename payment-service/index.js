import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3001",
  }),
);
app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const producer = kafka.producer();

const connection= async()=>{
  try {
    await producer.connect();
    console.log("Producer connected");
    
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
}
   
app.post("/payment-service", async(req, res) => {
    const {cart} =req.body
    //Assume that we do a auth check and it verifies the user is logged in and has a valid session 
    const userId = '123'

    console.log('payment-service hit');
    //TODO: payment integration with stripe or paypal or any other payment gateway 

    //KAFKA  
    await producer.send({
      topic: "payment-successful",
      messages: [{value: JSON.stringify({ userId, cart })}], 
    })
    return res.status(200).json({ message: "Payment successful" }); 
})

app.use((err, req, res, next) => {
  res.status(err.status || 500).send(err.message);
});

app.listen(8000, () => {
  connection();
  console.log("Payment service is running on port 8000");
});
