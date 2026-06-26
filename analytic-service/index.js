import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful", "order-successful", "email-successful"],
      fromBeginning: false,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successful":
            {
              const value = JSON.parse(message.value.toString());
              const { userId, cart } = value;
              const totalAmount = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);
              console.log(
                `Analytic:user paid ${totalAmount} for userId: ${userId}`,
              );
            }
            break;

          case "order-successful":
            {
              const value = JSON.parse(message.value.toString());
              const { userId, orderId } = value;
              console.log(
                `Analytic:order created for userId: ${userId} with orderId: ${orderId}`,
              );
            }
            break;

           case "email-successful":
            {
              const value = JSON.parse(message.value.toString());
              const { userId, emailId } = value;
              console.log(
                `Analytic:email sent for userId: ${userId} with emailId: ${emailId}`,
              ); 
            }
            break;

          default:
            break;
        }
      },
    });
  } catch (error) {
    console.error("Error connecting to Kafka:", error);
  }
};
run();
