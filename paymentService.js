import amqp from "amqplib";

const receivedMessage = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    // create the exchange
    const exchange = "notification_exchange";
    await channel.assertExchange(exchange, "topic", { durable: false });

    // create the queue
    const queue = "payment_notification_service";
    await channel.assertQueue(queue, { durable: false });

    // bind the queue to the exchange with the routing key
    await channel.bindQueue(queue, exchange, "payment.*");

    // consume the message
    await channel.consume(queue, (msg) => {
      if (msg) {
        const payment = JSON.parse(msg.content.toString());
        console.log("Received payment:", payment);
        channel.ack(msg);
      }
      {
        noAck: true;
      }
    });
  } catch (error) {
    console.log("Error while receiving the payment message", error);
  }
};

receivedMessage();
