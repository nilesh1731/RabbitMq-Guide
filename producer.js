import amqp from "amqplib";

async function sendToDelayedQueue(batchId, orders, delay) {
  // create the connection
  const connection = await amqp.connect("amqp://localhost");
  // create the channel
  const channel = await connection.createChannel();

  // create the exchange
  const exchangeName = "delayed_exchange";
  const exchangeType = "x-delayed-message";

  await channel.assertExchange(exchangeName, exchangeType, {
    arguments: {
      "x-delayed-type": "direct",
    },
  });

  // create the queue
  const queue = "delayed_order_updates_queue";
  await channel.assertQueue(queue, {
    durable: false,
  });
  await channel.bindQueue(queue, exchangeName, "");

  const message = JSON.stringify({
    batchId,
    orders,
  });

  // publish the channel
  channel.publish(exchangeName, "", Buffer.from(message), {
    headers: { "x-delay": delay },
  });

  console.log(
    `Sent batch ${batchId} update task to delayed queue with ${delay}ms delay`
  );

  await channel.close();
  await connection.close();
}
const processBatchOrders = async () => {
  const batchId = generateBatchId();
  const orders = collectOrdersForBatch();

  console.log(
    `Processing batch ${batchId} with orders: ${JSON.stringify(orders)}`
  );

  // update the inventory, generate shipping labels
  await processOrders(orders);

  // Send delayed message to update order status
  const delay = 10000;
  sendToDelayedQueue(batchId, orders, delay);
};

async function processOrders(orders) {
  // Simulate processing each order (update inventory, generate shipping labels, etc.)
  for (const order of orders) {
    console.log(
      `Processing order ${order.orderId}: ${order.item} x${order.quantity}`
    );
    // Simulate some async work
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  console.log("All orders processed successfully");
}

function generateBatchId() {
  return "batch_" + Date.now();
}

function collectOrdersForBatch() {
  return [
    { orderId: 1, item: "Laptop", quantity: 1 },
    { orderId: 2, item: "Smartphone", quantity: 2 },
  ];
}
processBatchOrders();
