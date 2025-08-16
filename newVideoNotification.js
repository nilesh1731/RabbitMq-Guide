import amqp from "amqplib";

export const consumeNewVideoNotification = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    // exchange information
    const exchangeName = "header_exchange";
    const exchangeType = "headers";

    // create the exchange
    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });

    // queue creation
    const q = await channel.assertQueue("", { exclusive: true });
    console.log("waiting for the new video nofication");

    await channel.bindQueue(q.queue, exchangeName, "", {
      "x-match": "all",
      notification_type: "new_video",
      "content-type": "video",
    });

    // consume the message
    channel.consume(q.queue, (msg) => {
      if (msg) {
        console.log("Received new video notification:", msg.content.toString());
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming new video notification", error);
  }
};

consumeNewVideoNotification();
