import amqp from "amqplib";

const sendMessage = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost");
    // create the channel
    const channel = await connection.createChannel();

    // exchane information
    const exchangeName = "priority_exchange";
    const queue = "priority_queue";
    const routingKey = "priority_routing_key";

    //create the exchange
    await channel.assertExchange(exchangeName, "direct", { durable: false });

    // create the queue
    await channel.assertQueue(queue, {
      durable: false,
      arguments: {
        "x-max-priority": 10,
      },
    });

    // connect the queue with the exchange
    await channel.bindQueue(queue, exchangeName, routingKey);

    const data = [
      {
        msg: "Hello world : 1",
        priority: 1,
      },
      {
        msg: "Hello world : 2",
        priority: 1,
      },
      {
        msg: "Hello world : 3",
        priority: 2,
      },
    ];

    data.map((msg) => {
      channel.publish(exchangeName, routingKey, Buffer.from(msg.msg), {
        priority: msg.priority,
      });
    });
    console.log("Messages sent successfully");

    // close the connection
    setTimeout(() => {
      channel.close();
      connection.close();
    }, 500);
  } catch (error) {
    console.error("Error while sending message :", error);
  }
};

sendMessage();
