import amqp from "amqplib";

async function reciveMail() {
  try {
    // create connection for the consumer
    const connection = await amqp.connect("amqp://localhost:5672");
    // create the channel
    const channel = await connection.createChannel();
    // declare the exchange
    const mail_exchange = "mail_exchange";
    await channel.assertExchange(mail_exchange, "direct", { durable: true });
    // declare the two queues
    const subscribedQueue = "subscribed_queue";
    const unsubscribedQueue = "unsubscribed_queue";
    await channel.assertQueue(subscribedQueue, { durable: true });
    await channel.assertQueue(unsubscribedQueue, { durable: true });
    // bind the queues to the exchange
    await channel.bindQueue(subscribedQueue, mail_exchange, "subscribed");
    await channel.bindQueue(unsubscribedQueue, mail_exchange, "unsubscribed");
    // consume messages from the subscribed queue
    channel.consume(subscribedQueue, (msg) => {
      if (msg) {
        const email = JSON.parse(msg.content.toString());
        console.log("Received email for subscribed user:", email);
        channel.ack(msg);
      }
    });
    // consume messages from the unsubscribed queue
    channel.consume(unsubscribedQueue, (msg) => {
      if (msg) {
        const email = JSON.parse(msg.content.toString());
        console.log("Received email for unsubscribed user:", email);
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log(error);
  }
}
reciveMail();
