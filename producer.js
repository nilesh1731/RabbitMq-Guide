import amqp from "amqplib";

const sendNotification = async (headers, message) => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();
    // Exchange details
    const exchangeName = "header_exchange";
    const exchangeType = "headers";
    // create the exchange
    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });

    // publish the message
    channel.publish(exchangeName, "", Buffer.from(message), {
      persistent: true,
      headers,
    });

    console.log("Notification sent successfully");

    setTimeout(() => {
      channel.close();
      connection.close();
    }, 500);
  } catch (error) {
    console.log("Error while sending the Notification", error);
  }
};

sendNotification(
  {
    "x-match": "all",
    "notification_type": "new_video",
    "content-type": "video",
  },
  "New video uploaded successfully"
);

sendNotification(
  {
    "x-match": "all",
    notification_type: "live_stream",
    "content-type": "gaming",
  },
  "Live stream started successfully"
);

sendNotification(
  {
    "x-match": "any",
    "notification-type": "comment",
    "content-type": "text",
  },
  "New comment added successfully"
);

sendNotification(
  {
    "x-match": "like",
    notification_type: "like",
    "content-type": "text",
  },
  "New like added successfully"
);
