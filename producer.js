import amqp from "amqplib";

// Topic Exchange for payment processed and order processed

const sendMessage = async (routingKey, message) => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create a channel
    const channel = await connection.createChannel();

    // create the exchange
    const exchange = "notification_exchange";
    await channel.assertExchange(exchange, "topic", { durable: false });

    // publish the message to the exchange with the routing key
    channel.publish(exchange, routingKey, Buffer.from(JSON.stringify(message)));
    console.log(
      `Message sent to exchange ${exchange} with routing key ${routingKey} with message ${JSON.stringify(
        message
      )}`
    );

    setTimeout(() => {
      channel.close();
      connection.close();
    });
  } catch (error) {
    console.log("Error while sending the message", error);
  }
};

sendMessage("payment.processed", {
  userId: 134,
  amount: 1000,
  message: "Payment processed successfully",
});

sendMessage("order.processed", {
  userId: 135,
  orderId: 567,
  message: "Order processed successfully",
});
