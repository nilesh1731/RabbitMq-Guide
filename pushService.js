import amqp from "amqplib";

const smsNotification = async () => {
  try {
    // create  the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    //exchange information
    const exchangeName = "new_product_launch";
    const exchangeType = "fanout";

    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });
    const q = await channel.assertQueue("", { exclusive: true });
    await channel.bindQueue(q.queue, exchangeName, "");
    channel.consume("", (msg) => {
      if (msg) {
        console.log(
          "Received SMS notification message",
          msg.content.toString()
        );
        // acknowledge the message
        channel.ack(msg);
      }
      {
        noAck: true;
      }
    });
  } catch (error) {
    console.log("Error while receiving the SMS notification message", error);
  }
};

smsNotification();
