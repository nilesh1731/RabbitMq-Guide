# 🐇 RabbitMQ Guide

## 📌 Introduction

RabbitMQ is an **open-source message broker** that enables different software applications to communicate by sending and receiving messages asynchronously. It acts as a middleman to ensure **reliable, decoupled, and scalable** message delivery.

---

## 📚 RabbitMQ Terminology

| Term         | Description                                                       |
| ------------ | ----------------------------------------------------------------- |
| **Producer** | Entity that creates and sends the message                         |
| **Queue**    | Stores messages until they are consumed (like a post office)      |
| **Consumer** | Entity that receives and processes the message                    |
| **Exchange** | Routes messages to queues based on rules (routing keys, bindings) |

💡 **Note:**

- Many producers can send messages to the same queue
- Many consumers can receive messages from the same queue

---

## 🔄 Types of Exchanges

1. **Direct** → Routes messages with a specific routing key to matching queues
2. **Topic** → Routes messages based on wildcard patterns in routing keys
3. **Fanout** → Broadcasts messages to all queues bound to the exchange
4. **Headers** → Routes messages based on header values instead of routing keys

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
```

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

## 📌 Topic Exchange

**Definition:**  
A **Topic Exchange** routes messages to one or more queues based on _pattern matching_ of the routing key using wildcards:

- `*` → matches exactly one word
- `#` → matches zero or more words

**Example Use Case:**
Send notifications to different services (e.g., Payment Service, Order Service) depending on the event type.

### 🔄 Flow of the Example

1. **Producer**

   - Connects to RabbitMQ
   - Declares a **topic exchange**: `notification_exchange`
   - Publishes messages with routing keys:
     - `payment.processed`
     - `order.processed`

2. **Order Service Consumer**

   - Declares queue: `order_notification_service`
   - Binds queue to exchange with routing key pattern: `order.*`
   - Receives **all messages starting with `order.`**

3. **Payment Service Consumer**

   - Declares queue: `payment_notification_service`
   - Binds queue to exchange with routing key pattern: `payment.*`
   - Receives **all messages starting with `payment.`**

4. **Message Routing**
   - `payment.processed` → Delivered only to **Payment Service**
   - `order.processed` → Delivered only to **Order Service**

### 📝 Key Points

- Topic exchange enables **selective message delivery**
- Routing keys + wildcards determine **which consumer gets the message**
- Useful for **event-driven architectures**

![Topic Exchange Flow](image-4.png)

### Producer Code

```javascript
import amqp from "amqplib";

// Topic Exchange for payment processed and order processed

const sendMessage = async (routingKey, message) => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // create a channel
    const channel = await connection.createChannel();

    // create the exchange
    const exchange = "notification_exchange";
    await channel.assertExchange(exchange, "topic", { durable: false });

    // publish the message to the exchange with the routing key
    channel.publish(exchange, routingKey, Buffer.from(JSON.stringify(message)));
    console.log(
      `Message sent to exchange ${exchange} with routing key ${routingKey} with message ${JSON.stringify(
        message
      )}`
    );

    setTimeout(() => {
      channel.close();
      connection.close();
    });
  } catch (error) {
    console.log("Error while sending the message", error);
  }
};

sendMessage("payment.processed", {
  userId: 134,
  amount: 1000,
  message: "Payment processed successfully",
});

sendMessage("order.processed", {
  userId: 135,
  orderId: 567,
  message: "Order processed successfully",
});
```

### Order Service Consumer

```javascript
import amqp from "amqplib";

const receivedMessage = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // Create the channel
    const channel = await connection.createChannel();

    // Create the exchange
    const exchange = "notification_exchange";
    await channel.assertExchange(exchange, "topic", { durable: false });

    // Create the queue
    const queue = "order_notification_service";
    await channel.assertQueue(queue, { durable: false });

    // Bind the queue to the exchange with the routing key
    await channel.bindQueue(queue, exchange, "order.*");
    console.log("Waiting for the message");

    channel.consume(
      queue,
      (message) => {
        if (message) {
          const order = JSON.parse(message.content.toString());
          console.log("Received order:", order);
          channel.ack(message); // Acknowledge the message
        }
      },
      {
        noAck: false,
      }
    );
  } catch (error) {
    console.error("Error while receiving order service notification", error);
  }
};

receivedMessage();
```

### Payment Service Consumer

```javascript
import amqp from "amqplib";

const receivedMessage = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // Create the channel
    const channel = await connection.createChannel();

    // Create the exchange
    const exchange = "notification_exchange";
    await channel.assertExchange(exchange, "topic", { durable: false });

    // Create the queue
    const queue = "payment_notification_service";
    await channel.assertQueue(queue, { durable: false });

    // Bind the queue to the exchange with the routing key
    await channel.bindQueue(queue, exchange, "payment.*");

    // Consume the message
    await channel.consume(
      queue,
      (msg) => {
        if (msg) {
          const payment = JSON.parse(msg.content.toString());
          console.log("Received payment:", payment);
          channel.ack(msg);
        }
      },
      {
        noAck: false,
      }
    );
  } catch (error) {
    console.log("Error while receiving the payment message", error);
  }
};

receivedMessage();
```

## 📢 Fanout Exchange

**Definition:**  
A **Fanout Exchange** broadcasts messages to **all queues bound to it**, regardless of the routing key. This is useful when you want to deliver the same message to **multiple consumers** simultaneously (e.g., push notifications, SMS, emails).

### 🔄 Flow of the Example

1. **Producer (`announceNewProduct`)**

   - Connects to RabbitMQ
   - Declares a **fanout exchange**: `new_product_launch`
   - Publishes a product launch message to the exchange
   - Message is sent to **all bound queues**

2. **Push Notification Consumer**

   - Declares an **anonymous queue** (auto-generated, exclusive)
   - Binds to `new_product_launch` exchange
   - Receives all new product launch messages as **push notifications**

3. **SMS Notification Consumer**
   - Declares another **anonymous queue**
   - Binds to `new_product_launch` exchange
   - Receives the same broadcast message as an **SMS notification**

### 📝 Key Points

- **No routing key filtering** → every consumer gets the message
- **Great for broadcast events** (e.g., new product launch, live updates)
- Each consumer creates its own queue and binds to the same fanout exchange
- Message gets **duplicated** across all queues

### Example Scenario

- Producer: `"Happy to share our new product launch!"`
- Push Notification Service → gets the message
- SMS Notification Service → gets the message
- Both consumers process the **same broadcasted event**

![Fanout Exchange Flow](image-5.png)

### Producer Code

```javascript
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
```

### Push Notification Consumer

```javascript
import amqp from "amqplib";

const pushNotification = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // Create the channel
    const channel = await connection.createChannel();

    // Exchange information
    const exchangeName = "new_product_launch";
    const exchangeType = "fanout";

    // Create the exchange
    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });

    const q = await channel.assertQueue("", { exclusive: true });
    await channel.bindQueue(q.queue, exchangeName, "");

    // Consume the message
    await channel.consume(
      q.queue,
      (msg) => {
        if (msg) {
          console.log(
            "Received message from exchange:",
            msg.content.toString()
          );
          channel.ack(msg);
        }
      },
      {
        noAck: false,
      }
    );
  } catch (error) {
    console.log("Error while receiving the push notification message", error);
  }
};

pushNotification();
```

### SMS Notification Consumer

```javascript
import amqp from "amqplib";

const smsNotification = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost:5672");
    // Create the channel
    const channel = await connection.createChannel();

    // Exchange information
    const exchangeName = "new_product_launch";
    const exchangeType = "fanout";

    await channel.assertExchange(exchangeName, exchangeType, {
      durable: false,
    });
    const q = await channel.assertQueue("", { exclusive: true });
    await channel.bindQueue(q.queue, exchangeName, "");

    channel.consume(
      q.queue,
      (msg) => {
        if (msg) {
          console.log(
            "Received SMS notification message",
            msg.content.toString()
          );
          // Acknowledge the message
          channel.ack(msg);
        }
      },
      {
        noAck: false,
      }
    );
  } catch (error) {
    console.log("Error while receiving the SMS notification message", error);
  }
};

smsNotification();
```

## 📰 Headers Exchange

**Definition:**  
A **Headers Exchange** routes messages based on **message headers** instead of routing keys.

- Headers are key–value pairs attached to the message
- Matching can be configured with:
  - `"x-match": "all"` → message must match **all headers**
  - `"x-match": "any"` → message must match **at least one header**

### 🔄 Flow of the Example

1. **Producer (`sendNotification`)**

   - Connects to RabbitMQ
   - Declares a **headers exchange**: `header_exchange`
   - Publishes notifications with different headers:
     - `notification_type: new_video`, `content-type: video`
     - `notification_type: live_stream`, `content-type: gaming`
     - `notification-type: comment`, `content-type: text` (x-match any)
     - `notification_type: like`, `content-type: text`

2. **New Video Notification Consumer**

   - Declares a queue
   - Binds with headers: `{ "x-match": "all", notification_type: "new_video", content-type: "video" }`
   - Receives only **new video notifications**

3. **Live Stream Notification Consumer**

   - Declares a queue
   - Binds with headers: `{ "x-match": "all", notification_type: "live_stream", content-type: "gaming" }`
   - Receives only **live stream notifications**

4. **Comment/Like Notification Consumer**
   - Declares a queue
   - Binds with headers: `{ "x-match": "any", notification-type: "comment", content-type: "text" }`
   - Receives messages that match **either** comment OR text

### 📝 Key Points

- Headers exchange ignores **routing keys**, it only looks at **headers metadata**
- `"x-match"` lets you control **strict vs loose matching**
- Best used when you want **flexible filtering** beyond string routing keys

### Example Scenario

- Producer: `"New video uploaded successfully"` → Delivered only to **New Video Consumer**
- Producer: `"Live stream started successfully"` → Delivered only to **Live Stream Consumer**
- Producer: `"New comment added successfully"` → Delivered to **CommentLike Consumer** (because it matches on `comment` or `text`)

![Headers Exchange Flow](image-6.png)

### Producer Code

```javascript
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
    notification_type: "new_video",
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
```

## new video notification

```javascript
import amqp from "amqplib";

export const consumeNewVideoNotification = async () => {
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

    // queue creation
    const q = await channel.assertQueue("", { exclusive: true });
    console.log("waiting for the new video nofication");

    await channel.bindQueue(q.queue, exchangeName, "", {
      "x-match": "all",
      notification_type: "new_video",
      "content-type": "video",
    });

    // consume the message
    channel.consume(q.queue, (msg) => {
      if (msg) {
        console.log("Received new video notification:", msg.content.toString());
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming new video notification", error);
  }
};

consumeNewVideoNotification();
```

## Live stream notification

```javascript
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
```

## commentLike notification

```javascript
import amqp from "amqplib";

const consumeCommentLikeNotification = async () => {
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

    // bind this queue with the exchange
    await channel.bindQueue(q.queue, exchangeName, "", {
      "x-match": "any",
      "notification-type": "comment",
      "content-type": "text",
    });
    console.log("Waiting for comment like notifications");
    // consume the channel
    channel.consume(q.queue, (msg) => {
      if (msg) {
        console.log(
          "Received comment like notification:",
          msg.content.toString()
        );
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming comment like notification", error);
  }
};

consumeCommentLikeNotification();
```

Perfect 👌 Let’s make **README-style notes** for your **Priority Queue** example, consistent with the earlier exchange explanations.

Here’s a polished version:

---

# 🥇 Priority Queue in RabbitMQ

### 📌 What is a Priority Queue?

- A **Priority Queue** allows messages to be delivered **based on priority levels** rather than just FIFO order.
- Messages with higher priority values are consumed **first**, regardless of when they were sent.
- Useful when some tasks are **more critical** than others (e.g., urgent notifications vs. regular updates).

---

## 🔄 Flow of the Example

### 1️⃣ Producer (`sendMessage.js`)

- Creates a **direct exchange**: `priority_exchange`.
- Declares a **queue**: `priority_queue` with argument:
  ```json
  { "x-max-priority": 10 }
  ```

````

→ allows priority levels from **0 to 10**.

* Binds the queue to the exchange with `priority_routing_key`.
* Publishes 3 messages with different priorities:

  * `"Hello world : 1"` → priority 1
  * `"Hello world : 2"` → priority 1
  * `"Hello world : 3"` → priority 2

✅ Messages are still sent in order, but RabbitMQ **delivers higher priority messages first**.

---

### 2️⃣ Consumer (`consumeMessage.js`)

* Connects to RabbitMQ.
* Declares the same exchange and queue with `x-max-priority`.
* Consumes messages from the queue.
* Output order will respect **priority**, e.g.:

```
Message received: Hello world : 3   // priority 2
Message received: Hello world : 1   // priority 1
Message received: Hello world : 2   // priority 1
```

---

## 📝 Key Points

* **`x-max-priority`** must be set on the queue to enable priorities.
* Higher number = higher priority.
* If two messages have the same priority → FIFO order is maintained.
* Too high `x-max-priority` may consume extra memory → set wisely based on use case.

---

## 💡 Example Use Cases

* Handling **urgent alerts** before regular logs.
* Serving **premium users' tasks** before free users'.
* Processing **time-sensitive jobs** like fraud detection, before batch jobs.

---
 ## producer code

 ```javascript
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

 ```

 ## consumer code

 ```javascript
 import amqp from "amqplib";

const consumeMessage = async () => {
  try {
    // create the connection
    const connection = await amqp.connect("amqp://localhost");
    // create the channel
    const channel = await connection.createChannel();
    // create the exchange
    const exchangeName = "priority_exchange";
    const queue = "priority_queue";
    const routingKey = "priority_routing_key";

    await channel.assertExchange(exchangeName, "direct", { durable: false });

    // create the queue
    await channel.assertQueue(queue, {
      durable: false,
      arguments: { "x-max-priority": 10 },
    });

    await channel.bindQueue(queue, exchangeName, routingKey);

    await channel.consume(queue, (msg) => {
      if (msg) {
        console.log("Message received: ", msg.content.toString());
        channel.ack(msg);
      }
    });
  } catch (error) {
    console.log("Error while consuming the message ", error);
  }
};

consumeMessage();

```

# Delayed Queue Implementation Notes

## Overview
This implementation demonstrates a delayed queue pattern using RabbitMQ's "x-delayed-message" exchange to handle order processing with delayed status updates.

## Key Components

### 1. Delayed Exchange Setup
- Uses RabbitMQ's plugin `rabbitmq_delayed_message_exchange`
- Exchange type: `x-delayed-message`
- Configured with `x-delayed-type: direct` to behave like a direct exchange after delay

### 2. Producer Workflow
1. **Batch Processing**:
   - Generates a batch ID
   - Collects sample orders (Laptop and Smartphone in this example)
   - Processes orders (simulates inventory update and shipping label generation)

2. **Delayed Message Sending**:
   - Creates connection and channel
   - Declares delayed exchange with proper arguments
   - Binds queue to exchange
   - Publishes message with `x-delay` header (10,000ms in this case)
   - Message contains batch ID and orders data

### 3. Consumer Workflow
1. **Message Consumption**:
   - Creates connection and channel
   - Asserts the same queue as producer
   - Consumes messages with manual acknowledgments
   - Processes message by updating order status (simulated)

## Technical Details

### Producer Code Highlights
- Uses `amqplib` for RabbitMQ connectivity
- Message structure:
  ```json
  {
    "batchId": "batch_[timestamp]",
    "orders": [array of order objects]
  }
  ```
- Delay is set via message headers: `{ "x-delay": delay }`

### Consumer Code Highlights
- Uses manual acknowledgments (`noAck: false`)
- Processes message by:
  1. Parsing JSON content
  2. Extracting batch ID
  3. Simulating status update (1 second delay)
  4. Acknowledging message

## Use Case
This pattern is useful for:
- Delayed order status updates (e.g., mark as shipped after processing)
- Scheduled notifications
- Any workflow requiring deferred processing

## Best Practices Observed
1. **Resource Management**:
   - Producer closes channel and connection after sending
   - Consumer maintains persistent connection for listening

2. **Message Handling**:
   - Proper message acknowledgment
   - JSON serialization for structured data

3. **Error Handling**:
   - (Note: Actual error handling would be needed in production code)

## Potential Improvements
1. Add error handling for connection/channel operations
2. Implement message retry logic for failed processing
3. Add logging for production monitoring
4. Make queue durable for persistence
5. Add configuration for connection parameters

## Diagram Explanation
The diagram (referenced as image-7.png) likely shows:
1. Producer sending messages to delayed exchange
2. Exchange holding messages until delay period expires
3. Messages being routed to queue after delay
4. Consumer processing messages from queue

This implementation provides a robust pattern for delayed message processing in distributed systems.
---

## 🚀 Quick Setup with Docker

### Prerequisites
- [Docker](https://docs.docker.com/get-docker/) installed on your machine
- Node.js and npm installed

### Steps

1. **Clone this repository**
   ```bash
   git clone https://github.com/nilesh1731/RabbitMq-Guide.git
   cd RabbitMq-Guide
   ```

2. **Start RabbitMQ with Docker Compose**
   ```bash
   docker-compose up -d
   ```
   This will start RabbitMQ with the delayed message exchange plugin enabled.

3. **Install Node.js dependencies**
   ```bash
   npm install amqplib
   ```

4. **Access RabbitMQ Management UI**
   - URL: [http://localhost:15672](http://localhost:15672)
   - Username: `guest`
   - Password: `guest`

5. **Run the examples**
   ```bash
   # Terminal 1 - Run consumer (waits for messages)
   node consumer.js

   # Terminal 2 - Run producer (sends messages)
   node producer.js
   ```

### Port Configuration
- **5672** → RabbitMQ messaging port
- **15672** → RabbitMQ Management UI port
- **15692** → Prometheus metrics port (optional)

---

## 🎯 What You've Learned

- **Message Broker Basics**: Understanding producers, consumers, queues, and exchanges
- **Exchange Types**: Direct, Topic, Fanout, and Headers exchanges with real examples
- **Advanced Features**: Priority queues and delayed message processing
- **Docker Integration**: Running RabbitMQ with plugins using Docker
- **Best Practices**: Proper message acknowledgment, error handling, and resource management

---

## 📝 Contributing

Feel free to contribute to this guide by:
- Adding more examples
- Improving documentation
- Fixing bugs or issues
- Suggesting new features

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 🙏 Acknowledgments

- [RabbitMQ Official Documentation](https://www.rabbitmq.com/docs)
- [amqplib Node.js Client](https://github.com/amqp-node/amqplib)
- Community examples and best practices

---

**Happy Messaging! 🐰📨**
````
