import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const producer = kafka.producer(); 
const consumer = kafka.consumer({ groupId: "order-service" });

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: "payment-successful",
      fromBeginning: false,
    }); 

    await consumer.run({
        eachMessage:async({topic, partition, message})=>{
            const value= JSON.parse(message.value.toString());
            const {userId, cart} = value;
            
            //TODO: Create order on DB
            const dummyOrderId= '01234567'
            console.log(`Order: order created for userId: ${userId} with orderId: ${dummyOrderId}`);

            await producer.send({
                topic: "order-successful",
                messages: [{value: JSON.stringify({ userId, orderId: dummyOrderId })}],
            })
        }
    });
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};
run();
