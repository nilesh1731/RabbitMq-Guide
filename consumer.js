import amqp from "amqplib";

async function processOrderUpdates() {
  // create the connection
  const connection = await amqp.connect("amqp://localhost");
  // create the channel
  const channel = await connection.createChannel();
  const queue = "delayed_order_updates_queue";
  await channel.assertQueue(queue, { durable: false });
  await channel.consume(queue, async (msg) => {
    if (msg) {
      console.log("Message received: ", msg.content.toString());
      const { batchId } = JSON.parse(msg.content.toString());
      await updateOrderStatus(batchId);
      channel.ack(msg);
    }
  }, {
    noAck: false
  });
}

function updateOrderStatus(batchId) {
  return new Promise((resolve) => {
    setTimeout(() => {
      console.log(`Order status updated for ${batchId}`);
      resolve();
    }, 1000);
  });
}

processOrderUpdates();