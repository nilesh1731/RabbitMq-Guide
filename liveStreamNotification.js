import amqp from "amqplib";

const consumeliveStreamNofication = async () => {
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

    // bind the queue with exchange
    await channel.bindQueue(q.queue, exchangeName, "", {
      "x-match": "all",
      notification_type: "live_stream",
      "content-type": "gaming",
    });
    console.log("Waiting for live stream notifications");
    // consume the messages
    channel.consume(q.queue, (msg) => {
      if (msg) {
        console.log(
          "Received live stream notification:",
          msg.content.toString()
        );
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consumeing live stream Notification");
  }
};

consumeliveStreamNofication();
