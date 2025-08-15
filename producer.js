import amqp from "amqplib";

async function sendMail() {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();

    // declare the exchange
    const mail_exchange = "mail_exchange";
    await channel.assertExchange(mail_exchange, "direct", { durable: true });

    // declare the two queue
    const subscribedQueue = "subscribed_queue";
    const unsubscribedQueue = "unsubscribed_queue";
    await channel.assertQueue(subscribedQueue, { durable: true });
    await channel.assertQueue(unsubscribedQueue, { durable: true });

    // Declare the routing keys
    const routingKeySubscribed = "subscribed";
    const routingKeyUnsubscribed = "unsubscribed";

    // Bind the queues to the exchange with the routing keys
    await channel.bindQueue(
      subscribedQueue,
      mail_exchange,
      routingKeySubscribed
    );
    await channel.bindQueue(
      unsubscribedQueue,
      mail_exchange,
      routingKeyUnsubscribed
    );

    // create two message for the subscribed and unsubscribed
    const subscribedMessage = {
      to: "subscribed@example.com",
      subject: "Welcome to our newsletter!",
      body: "Thank you for subscribing the news we will appreciate your feedback.",
    };

    const unsubscribedMessage = {
      to: "unsubscribe@example.com",
      subject: "You have been unsubscribed",
      body: "We are sorry to see you go. Please subscribe to our newsletter again to get updates.",
    };

    // Publish the messages to the exchange with the appropriate routing keys
    channel.publish(
      mail_exchange,
      routingKeySubscribed,
      Buffer.from(JSON.stringify(subscribedMessage))
    );
    channel.publish(
      mail_exchange,
      routingKeyUnsubscribed,
      Buffer.from(JSON.stringify(unsubscribedMessage))
    );

    // close the connection
    setTimeout(() => {
      channel.close();
      connection.close();
    }, 500);
  } catch (error) {
    console.error("Error sending mail:", error);
  }
}

sendMail();
