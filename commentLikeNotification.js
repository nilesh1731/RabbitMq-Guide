import amqp from "amqplib";

const consumeCommentLikeNotification = async () => {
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
    // create the temp queue
    const q = await channel.assertQueue("", { exclusive: true });

    // bind this queue with the exchange
    await channel.bindQueue(q.queue, exchangeName, "", {
      "x-match": "any",
      "notification-type": "comment",
      "content-type": "text",
    });
    console.log("Waiting for comment like notifications");
    // consume the channel
    channel.consume(q.queue, (msg) => {
      if (msg) {
        console.log(
          "Received comment like notification:",
          msg.content.toString()
        );
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming comment like notification", error);
  }
};

consumeCommentLikeNotification();
