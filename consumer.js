import amqp from "amqplib";

const consumeMessage = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost");
    // create the channel
    const channel = await connection.createChannel();
    // create the exchange
    const exchangeName = "priority_exchange";
    const queue = "priority_queue";
    const routingKey = "priority_routing_key";

    await channel.assertExchange(exchangeName, "direct", { durable: false });

    // create the queue
    await channel.assertQueue(queue, {
      durable: false,
      arguments: { "x-max-priority": 10 },
    });

    await channel.bindQueue(queue, exchangeName, routingKey);

    await channel.consume(queue, (msg) => {
      if (msg) {
        console.log("Message received: ", msg.content.toString());
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming the message ", error);
  }
};

consumeMessage();
