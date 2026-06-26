import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "email-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const producer = kafka.producer(); 
const consumer = kafka.consumer({ groupId: "email-service-v1" });

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: "order-successful",
      fromBeginning: false,
    }); 

    await consumer.run({
        eachMessage:async({topic, partition, message})=>{
            const value= JSON.parse(message.value.toString());
            const {userId, orderId} = value;
            
            //TODO: send email 
            const dummyEmailId= '999999'
            console.log(`Email: email sent to userId: ${userId} for orderId: ${orderId}`);

            await producer.send({
                topic: "email-successful",
                messages: [{value: JSON.stringify({ userId, emailId: dummyEmailId })}],
            })
        }
    });
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};
run();
