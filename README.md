# 🐇 RabbitMQ Guide

## 📌 Introduction

RabbitMQ is an **open-source message broker** that enables different software applications to communicate by sending and receiving messages asynchronously.  
It acts as a middleman to ensure **reliable, decoupled, and scalable** message delivery.

---

## 📚 RabbitMQ Terminology (Jargon)

| Term       | Description |
|------------|-------------|
| **Producer** | Entity that creates and sends the message. |
| **Queue**    | Stores messages until they are consumed (like a post office). |
| **Consumer** | Entity that receives and processes the message. |
| **Exchange** | Routes messages to queues based on rules (routing keys, bindings). |

💡 **Note:**  
- Many producers can send messages to the same queue.  
- Many consumers can receive messages from the same queue.

---

## 🔄 Types of Exchanges

1. **Direct** → Routes messages with a specific routing key to matching queues.  
2. **Topic** → Routes messages based on wildcard patterns in routing keys.  
3. **Fanout** → Broadcasts messages to all queues bound to the exchange.  
4. **Headers** → Routes messages based on header values instead of routing keys.

---

## 📌 Scenario 1 — Single Producer & Consumer

![Single Producer Consumer](image.png)

### **Producer Code**
```javascript
import amqp from "amqplib";

async function sendMail() {
  try {
    const connection = await amqp.connect("amqp://localhost");
    const channel = await connection.createChannel();

    const exchange = "mail_exchange";
    const queueName = "mail_queue";
    const routingKey = "send_mail";
    const message = {
      to: "testuser@gmail.com",
      from: "noreply@example.com",
      subject: "Test Email",
      text: "This is a test email",
    };

    await channel.assertExchange(exchange, "direct", { durable: true });
    await channel.assertQueue(queueName, { durable: true });
    await channel.bindQueue(queueName, exchange, routingKey);

    channel.publish(exchange, routingKey, Buffer.from(JSON.stringify(message)));
    console.log("✅ Mail sent:", message);

    setTimeout(async () => {
      await channel.close();
      await connection.close();
      console.log("🔌 Connection closed");
    }, 1000);
  } catch (error) {
    console.error("❌ Error sending mail:", error);
  }
}

sendMail();
````

### **Consumer Code**

```javascript
import amqp from "amqplib";

async function consumeMail() {
  try {
    const connection = await amqp.connect("amqp://localhost");
    const channel = await connection.createChannel();

    const queueName = "mail_queue";
    await channel.assertQueue(queueName, { durable: true });

    console.log(`📥 Waiting for messages in queue: ${queueName}`);

    channel.consume(
      queueName,
      (msg) => {
        if (msg) {
          const content = JSON.parse(msg.content.toString());
          console.log("📨 Received message:", content);
          channel.ack(msg);
        }
      },
      { noAck: false }
    );
  } catch (error) {
    console.error("❌ Error consuming mail:", error);
  }
}

consumeMail();
```

---

## 📌 Scenario 2 — Multiple Queues with Routing Keys

![Multiple Queue Scenario](image-3.png)

### **Producer Code**

```javascript
import amqp from "amqplib";

async function sendMail() {
  try {
    const connection = await amqp.connect("amqp://localhost:5672");
    const channel = await connection.createChannel();

    const mail_exchange = "mail_exchange";
    await channel.assertExchange(mail_exchange, "direct", { durable: true });

    const subscribedQueue = "subscribed_queue";
    const unsubscribedQueue = "unsubscribed_queue";
    await channel.assertQueue(subscribedQueue, { durable: true });
    await channel.assertQueue(unsubscribedQueue, { durable: true });

    const routingKeySubscribed = "subscribed";
    const routingKeyUnsubscribed = "unsubscribed";

    await channel.bindQueue(subscribedQueue, mail_exchange, routingKeySubscribed);
    await channel.bindQueue(unsubscribedQueue, mail_exchange, routingKeyUnsubscribed);

    const subscribedMessage = {
      to: "subscribed@example.com",
      subject: "Welcome to our newsletter!",
      body: "Thank you for subscribing. We appreciate your feedback.",
    };

    const unsubscribedMessage = {
      to: "unsubscribe@example.com",
      subject: "You have been unsubscribed",
      body: "We are sorry to see you go. Please subscribe again for updates.",
    };

    channel.publish(mail_exchange, routingKeySubscribed, Buffer.from(JSON.stringify(subscribedMessage)));
    channel.publish(mail_exchange, routingKeyUnsubscribed, Buffer.from(JSON.stringify(unsubscribedMessage)));

    setTimeout(() => {
      channel.close();
      connection.close();
    }, 500);
  } catch (error) {
    console.error("Error sending mail:", error);
  }
}

sendMail();
```

### **Consumer Code**

```javascript
import amqp from "amqplib";

async function receiveMail() {
  try {
    const connection = await amqp.connect("amqp://localhost:5672");
    const channel = await connection.createChannel();

    const mail_exchange = "mail_exchange";
    await channel.assertExchange(mail_exchange, "direct", { durable: true });

    const subscribedQueue = "subscribed_queue";
    const unsubscribedQueue = "unsubscribed_queue";
    await channel.assertQueue(subscribedQueue, { durable: true });
    await channel.assertQueue(unsubscribedQueue, { durable: true });

    await channel.bindQueue(subscribedQueue, mail_exchange, "subscribed");
    await channel.bindQueue(unsubscribedQueue, mail_exchange, "unsubscribed");

    channel.consume(subscribedQueue, (msg) => {
      if (msg) {
        const email = JSON.parse(msg.content.toString());
        console.log("📧 Subscribed user email:", email);
        channel.ack(msg);
      }
    });

    channel.consume(unsubscribedQueue, (msg) => {
      if (msg) {
        const email = JSON.parse(msg.content.toString());
        console.log("📧 Unsubscribed user email:", email);
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.error(error);
  }
}

receiveMail();
```

---

## 🚀 Quick Setup
---

## 🚀 Quick Setup with Docker

1. **Install Docker**  
   [Download & Install Docker](https://docs.docker.com/get-docker/)

2. **Pull RabbitMQ (with Management Plugin)**
   ```bash
   docker pull rabbitmq:management


3. **Run RabbitMQ Container**

   ```bash
   docker run -d \
     --name rabbitmq \
     -p 5672:5672 \
     -p 15672:15672 \
     rabbitmq:management
   ```

   * **5672** → Port for RabbitMQ messaging.
   * **15672** → Port for RabbitMQ Management UI.
   * Access Management UI at: [http://localhost:15672](http://localhost:15672)
     (Default username: `guest`, password: `guest`)

4. **Install Dependencies**

   ```bash
   npm install amqplib
   ```

5. **Run Producer**

   ```bash
   node producer.js
   ```

6. **Run Consumer**

   ```bash
   node consumer.js
   ```

```

```


