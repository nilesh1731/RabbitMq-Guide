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

## 🥇 Priority Queue in RabbitMQ

**Definition:**  
A **Priority Queue** allows messages to be delivered **based on priority levels** rather than just FIFO order. Messages with higher priority values are consumed **first**, regardless of when they were sent.

**Example Use Case:**  
Handle urgent tasks before regular ones (e.g., priority alerts, premium user requests, time-critical operations).

### 🔄 Flow of the Example

1. **Producer (`sendMessage.js`)**

   - Creates a **direct exchange**: `priority_exchange`
   - Declares a **queue**: `priority_queue` with argument:
     ```json
     { "x-max-priority": 10 }
     ```
     → allows priority levels from **0 to 10**
   - Binds the queue to the exchange with `priority_routing_key`
   - Publishes 3 messages with different priorities:
     - `"Hello world : 1"` → priority 1
     - `"Hello world : 2"` → priority 1
     - `"Hello world : 3"` → priority 2

2. **Consumer (`consumeMessage.js`)**
   - Connects to RabbitMQ
   - Declares the same exchange and queue with `x-max-priority`
   - Consumes messages from the queue
   - Output order will respect **priority**, e.g.:
     ```
     Message received: Hello world : 3   // priority 2 (highest)
     Message received: Hello world : 1   // priority 1
     Message received: Hello world : 2   // priority 1
     ```

### 📝 Key Points

- **`x-max-priority`** must be set on the queue to enable priorities
- Higher number = higher priority
- If two messages have the same priority → FIFO order is maintained
- Too high `x-max-priority` may consume extra memory → set wisely based on use case

### 💡 Example Use Cases

- Handling **urgent alerts** before regular logs
- Serving **premium users' tasks** before free users'
- Processing **time-sensitive jobs** like fraud detection, before batch jobs

## 🐌 Lazy Loading Queue

**Definition:**  
A **Lazy Loading Queue** moves messages to disk as quickly as possible and only loads them into RAM when consumers are ready to process them. This is ideal for **handling large volumes of messages** without consuming excessive memory.

**Example Use Case:**  
Large batch processing jobs, data ingestion pipelines, backup processing, or any scenario with millions of messages that don't need immediate processing.

### 🔄 Flow of the Example

1. **Producer (`sendLargeDataset`)**

   - Sends thousands of messages to a lazy queue
   - Messages are immediately stored to disk rather than kept in memory
   - Allows for massive message volumes without memory issues

2. **Consumer (`processLargeDataset`)**
   - Messages are loaded from disk into RAM only when consumed
   - Processes messages one by one or in batches
   - Memory usage remains low even with millions of queued messages

### 📝 Key Components

- **Queue Declaration**: Uses `x-queue-mode: lazy` argument
- **Disk Storage**: Messages stored on disk instead of RAM
- **On-Demand Loading**: Messages loaded into memory only when needed
- **Memory Efficiency**: Dramatically reduces memory usage for large queues

### 💡 Example Use Cases

- **Batch Processing**: Handle millions of records without memory overflow
- **Data Ingestion**: Queue large datasets for processing
- **File Processing**: Queue file processing tasks
- **Backup Operations**: Queue backup jobs without memory concerns

### Producer Code

```javascript
import amqp from "amqplib";

const sendLargeDataset = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost");
    // Create the channel
    const channel = await connection.createChannel();

    // Exchange information
    const exchangeName = "lazy_exchange";
    const queue = "lazy_queue";
    const routingKey = "lazy_routing_key";

    // Create the exchange
    await channel.assertExchange(exchangeName, "direct", { durable: true });

    // Create the lazy queue
    await channel.assertQueue(queue, {
      durable: true,
      arguments: {
        "x-queue-mode": "lazy",
      },
    });

    // Bind the queue with the exchange
    await channel.bindQueue(queue, exchangeName, routingKey);

    // Send 10,000 messages (simulate large dataset)
    console.log("Starting to send large dataset...");
    for (let i = 1; i <= 10000; i++) {
      const message = {
        id: i,
        data: `Large data payload ${i}`,
        timestamp: new Date().toISOString(),
        processed: false,
      };

      channel.publish(
        exchangeName,
        routingKey,
        Buffer.from(JSON.stringify(message)),
        { persistent: true } // Make messages persistent
      );

      if (i % 1000 === 0) {
        console.log(`Sent ${i} messages`);
      }
    }

    console.log("All messages sent to lazy queue");

    // Close the connection
    setTimeout(() => {
      channel.close();
      connection.close();
    }, 1000);
  } catch (error) {
    console.error("Error while sending messages:", error);
  }
};

sendLargeDataset();
```

### Consumer Code

```javascript
import amqp from "amqplib";

const processLargeDataset = async () => {
  try {
    // Create the connection
    const connection = await amqp.connect("amqp://localhost");
    // Create the channel
    const channel = await connection.createChannel();

    // Create the exchange and queue
    const exchangeName = "lazy_exchange";
    const queue = "lazy_queue";

    await channel.assertExchange(exchangeName, "direct", { durable: true });

    // Assert the lazy queue
    await channel.assertQueue(queue, {
      durable: true,
      arguments: { "x-queue-mode": "lazy" },
    });

    // Set prefetch to control how many messages to load at once
    await channel.prefetch(10);

    console.log("Waiting for messages from lazy queue...");

    await channel.consume(queue, (msg) => {
      if (msg) {
        const data = JSON.parse(msg.content.toString());
        console.log(`Processing message ${data.id}: ${data.data}`);

        // Simulate processing time
        setTimeout(() => {
          channel.ack(msg);
        }, 100);
      }
    });
  } catch (error) {
    console.log("Error while consuming messages:", error);
  }
};

processLargeDataset();
```

### 📝 Key Points

- **`x-queue-mode: "lazy"`** must be set when declaring the queue
- **Disk Storage**: Messages are stored on disk, not in memory
- **Performance Trade-off**: Slightly slower message delivery but much lower memory usage
- **Durability**: Usually combined with durable queues and persistent messages
- **Prefetch Control**: Use `channel.prefetch()` to control memory usage during consumption

## ⏰ Delayed Queue (Message Scheduling)

**Definition:**
A **Delayed Queue** allows messages to be delivered after a specified delay period. This enables **scheduled message processing** and **deferred task execution**.

**Example Use Case:**
Order processing workflows, reminder notifications, scheduled reports, or any task that needs to be executed later.

### 🔄 Flow of the Example

1. **Producer (`processBatchOrders`)**

   - Processes a batch of orders immediately (inventory update, shipping labels)
   - Sends a delayed message to update order status later
   - Uses `x-delayed-message` exchange type with `x-delay` header (10 seconds)

2. **Consumer (`updateOrderStatus`)**
   - Waits for delayed messages
   - Processes order status updates after the delay period
   - Simulates updating order status in database

### 📝 Key Components

#### Delayed Exchange Setup

- Uses RabbitMQ plugin: `rabbitmq_delayed_message_exchange`
- Exchange type: `x-delayed-message`
- Configured with `x-delayed-type: direct`

#### Message Structure

```json
{
  "batchId": "batch_[timestamp]",
  "orders": [
    {
      "orderId": 1,
      "item": "Laptop",
      "quantity": 1
    }
  ]
}
```

### 💡 Example Use Cases

- **Order Processing**: Mark orders as "shipped" after processing delay
- **Reminder Systems**: Send follow-up emails after specific intervals
- **Scheduled Reports**: Generate reports at specific times
- **Rate Limiting**: Delay API calls to respect rate limits

### Producer Code

```javascript
import amqp from "amqplib";

async function sendToDelayedQueue(batchId, orders, delay) {
  // Create the connection
  const connection = await amqp.connect("amqp://localhost");
  // Create the channel
  const channel = await connection.createChannel();

  // Create the exchange
  const exchangeName = "delayed_exchange";
  const exchangeType = "x-delayed-message";

  await channel.assertExchange(exchangeName, exchangeType, {
    arguments: {
      "x-delayed-type": "direct",
    },
  });

  // Create the queue
  const queue = "delayed_order_updates_queue";
  await channel.assertQueue(queue, {
    durable: false,
  });
  await channel.bindQueue(queue, exchangeName, "");

  const message = JSON.stringify({
    batchId,
    orders,
  });

  // Publish the message with delay header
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

  // Update the inventory, generate shipping labels
  await processOrders(orders);

  // Send delayed message to update order status
  const delay = 10000; // 10 seconds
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
```

### Consumer Code

```javascript
import amqp from "amqplib";

async function processOrderUpdates() {
  // Create the connection
  const connection = await amqp.connect("amqp://localhost");
  // Create the channel
  const channel = await connection.createChannel();
  const queue = "delayed_order_updates_queue";
  await channel.assertQueue(queue, { durable: false });

  await channel.consume(
    queue,
    async (msg) => {
      if (msg) {
        console.log("Message received:", msg.content.toString());
        const { batchId } = JSON.parse(msg.content.toString());
        await updateOrderStatus(batchId);
        channel.ack(msg);
      }
    },
    {
      noAck: false,
    }
  );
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
```

### 📝 Key Points

- **Plugin Required**: Must install `rabbitmq_delayed_message_exchange` plugin
- **Exchange Type**: Use `x-delayed-message` with `x-delayed-type` argument
- **Delay Header**: Set delay using `x-delay` header in milliseconds
- **Message Persistence**: Consider making queues durable for production use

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
