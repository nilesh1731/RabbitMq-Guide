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
    const queue = "order_notification_service";
    await channel.assertQueue(queue, { durable: false });

    // bind the queue to the exchange with the routing key
    await channel.bindQueue(queue, exchange, "order.*");
    console.log("Waiting for the message");

    channel.consume(queue, (message) => {
      if (message) {
        const order = JSON.parse(message.content.toString());
        console.log("Received order:", order);
        channel.ack(message); // acknowledge the message
      }
      {
        noAck: false
      }
    });
  } catch (error) {
    console.error("Error while receiving order service notification", error);
  }
};

receivedMessage()