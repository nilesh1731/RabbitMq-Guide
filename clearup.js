import amqp from "amqplib";

async function cleanupExchange() {
  try {
    const connection = await amqp.connect("amqp://localhost:5672");
    const channel = await connection.createChannel();

    // Delete the existing exchange
    await channel.deleteExchange("mail_exchange");
    console.log("✅ Exchange 'mail_exchange' deleted");

    await channel.close();
    await connection.close();
  } catch (error) {
    console.error("Error during cleanup:", error.message);
  }
}

cleanupExchange();
