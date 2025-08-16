import amqp from "amqplib";

const pushNotification = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    // exchange information
    const exchangeName = "new_product_launch";
    const exchangeType = "fanout";

    // create the exchange
    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });

    const q = await channel.assertQueue("", { exclusive: true });
    await channel.bindQueue(q.queue, exchangeName, "");

    // consume the messge
    await channel.consume("", (msg) => {
      if (msg) {
        console.log("Received message from exchange:", msg.content.toString());
        channel.ack(msg);
      }
      {
        noAck: true;
      }
    });
  } catch (error) {
    console.log("Error while receiving the push notification message", error);
  }
};

pushNotification();
