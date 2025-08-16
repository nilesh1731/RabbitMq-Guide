import amqp from "amqplib";

export const announceNewProduct = async (product) => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    // exchange information
    const exchangeName = "new_product_launch";
    const exchangeType = "fanout";

    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });

    // publish the message
    channel.publish(exchangeName, "", Buffer.from(JSON.stringify(product)));
    console.log("Sent message", product);

    setTimeout(() => {
      channel.close();
      connection.close();
    }, 500);
  } catch (error) {
    console.log("Error while announcement", error);
  }
};

announceNewProduct(
  "Happy to share our new product launch! Please check it out."
);
