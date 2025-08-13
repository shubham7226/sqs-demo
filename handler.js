const AWS = require("aws-sdk");
const sqs = new AWS.SQS();
const lambda = new AWS.Lambda();

// Producer A - Sends messages A1-A10 to Group A
module.exports.producerA = async (event) => {
  console.log("Producer A started");

  const messageGroupId = "A";
  const messages = [];

  // Create 10 messages for group A
  for (let i = 1; i <= 10; i++) {
    messages.push({
      id: `A${i}`,
      group: messageGroupId,
      timestamp: new Date().toISOString(),
      data: `Message A${i} from Producer A`,
      sequence: i,
    });
  }

  console.log(
    `Generated ${messages.length} messages for Group ${messageGroupId}`
  );

  try {
    const timestamp = Date.now();
    const params = {
      QueueUrl: process.env.SQS_FIFO_QUEUE_URL,
      Entries: messages.map((message, index) => ({
        Id: `msg-${timestamp}-${index}`,
        MessageBody: JSON.stringify(message),
        MessageGroupId: messageGroupId,
        MessageDeduplicationId: `${messageGroupId}-${message.id}-${timestamp}`,
      })),
    };

    const result = await sqs.sendMessageBatch(params).promise();
    console.log(
      `Successfully sent ${result.Successful.length} messages to Group ${messageGroupId}`
    );

    if (result.Failed.length > 0) {
      console.error(
        `Failed to send ${result.Failed.length} messages:`,
        result.Failed
      );
    }

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Producer A completed successfully",
        messagesSent: result.Successful.length,
        messageGroup: messageGroupId,
      }),
    };
  } catch (error) {
    console.error("Producer A failed:", error);
    throw error;
  }
};

// Producer B - Sends messages B1-B10 to Group B
module.exports.producerB = async (event) => {
  console.log("Producer B started");

  const messageGroupId = "B";
  const messages = [];

  // Create 10 messages for group B
  for (let i = 1; i <= 10; i++) {
    messages.push({
      id: `B${i}`,
      group: messageGroupId,
      timestamp: new Date().toISOString(),
      data: `Message B${i} from Producer B`,
      sequence: i,
    });
  }

  console.log(
    `Generated ${messages.length} messages for Group ${messageGroupId}`
  );

  try {
    const timestamp = Date.now();
    const params = {
      QueueUrl: process.env.SQS_FIFO_QUEUE_URL,
      Entries: messages.map((message, index) => ({
        Id: `msg-${timestamp}-${index}`,
        MessageBody: JSON.stringify(message),
        MessageGroupId: messageGroupId,
        MessageDeduplicationId: `${messageGroupId}-${message.id}-${timestamp}`,
      })),
    };

    const result = await sqs.sendMessageBatch(params).promise();
    console.log(
      `Successfully sent ${result.Successful.length} messages to Group ${messageGroupId}`
    );

    if (result.Failed.length > 0) {
      console.error(
        `Failed to send ${result.Failed.length} messages:`,
        result.Failed
      );
    }

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Producer B completed successfully",
        messagesSent: result.Successful.length,
        messageGroup: messageGroupId,
      }),
    };
  } catch (error) {
    console.error("Producer B failed:", error);
    throw error;
  }
};

// Consumer - Processes messages maintaining order within each group
module.exports.consumer = async (event) => {
  console.log(`Consumer processing ${event.Records.length} messages`);

  const processedMessages = [];
  const failedMessages = [];
  const messagesByGroup = {};

  // Group messages by MessageGroupId for ordered processing
  for (const record of event.Records) {
    try {
      const message = JSON.parse(record.body);
      const group = message.group;

      if (!messagesByGroup[group]) {
        messagesByGroup[group] = [];
      }

      messagesByGroup[group].push({
        record,
        message,
        messageId: record.messageId,
      });

      processedMessages.push(message);
    } catch (error) {
      console.error(`Failed to parse message ${record.messageId}:`, error);
      failedMessages.push(record.messageId);
    }
  }

  // Process each group in order
  for (const [group, messages] of Object.entries(messagesByGroup)) {
    // Sort by sequence to maintain order within group
    const sortedMessages = messages.sort(
      (a, b) => a.message.sequence - b.message.sequence
    );

    console.log(
      `Processing Group ${group}: ${sortedMessages
        .map((m) => m.message.id)
        .join(" → ")}`
    );

    // Simulate processing each message in order
    for (const { message } of sortedMessages) {
      console.log(`Processed: ${message.id} (Sequence: ${message.sequence})`);
    }
  }

  console.log(
    `Batch complete: ${processedMessages.length} processed, ${failedMessages.length} failed`
  );
  console.log(`Groups processed: ${Object.keys(messagesByGroup).join(", ")}`);

  // Return failed messages for retry
  return {
    batchItemFailures: failedMessages.map((messageId) => ({
      itemIdentifier: messageId,
    })),
  };
};

// Trigger both producers simultaneously
module.exports.triggerBothProducers = async (event) => {
  console.log("Triggering both producers");

  try {
    const producerAParams = {
      FunctionName: process.env.PRODUCER_A_FUNCTION_NAME,
      InvocationType: "Event",
      Payload: JSON.stringify({ source: "manual-trigger" }),
    };

    const producerBParams = {
      FunctionName: process.env.PRODUCER_B_FUNCTION_NAME,
      InvocationType: "Event",
      Payload: JSON.stringify({ source: "manual-trigger" }),
    };

    await Promise.all([
      lambda.invoke(producerAParams).promise(),
      lambda.invoke(producerBParams).promise(),
    ]);

    console.log("Both producers triggered successfully");

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Both producers triggered successfully",
        timestamp: new Date().toISOString(),
      }),
    };
  } catch (error) {
    console.error("Failed to trigger producers:", error);
    throw error;
  }
};

// Scheduled producer trigger (runs daily)
module.exports.scheduledProducerTrigger = async (event) => {
  console.log("Scheduled producer trigger started");

  try {
    const payload = {
      source: "scheduled-trigger",
      scheduledTime: new Date().toISOString(),
    };

    await Promise.all([
      lambda
        .invoke({
          FunctionName: process.env.PRODUCER_A_FUNCTION_NAME,
          InvocationType: "Event",
          Payload: JSON.stringify(payload),
        })
        .promise(),
      lambda
        .invoke({
          FunctionName: process.env.PRODUCER_B_FUNCTION_NAME,
          InvocationType: "Event",
          Payload: JSON.stringify(payload),
        })
        .promise(),
    ]);

    console.log("Scheduled producers triggered successfully");

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Scheduled producers triggered successfully",
        timestamp: new Date().toISOString(),
      }),
    };
  } catch (error) {
    console.error("Scheduled producer trigger failed:", error);
    throw error;
  }
};

// Monitor queue and trigger consumer if needed
module.exports.scheduledConsumerTrigger = async (event) => {
  console.log("Checking queue for messages");

  try {
    const queueAttributes = await sqs
      .getQueueAttributes({
        QueueUrl: process.env.SQS_FIFO_QUEUE_URL,
        AttributeNames: ["ApproximateNumberOfMessages"],
      })
      .promise();

    const messageCount = parseInt(
      queueAttributes.Attributes.ApproximateNumberOfMessages
    );
    console.log(`Queue has ${messageCount} messages`);

    if (messageCount === 0) {
      console.log("No messages to process");
      return {
        statusCode: 200,
        body: JSON.stringify({
          message: "No messages in queue",
          messageCount: 0,
        }),
      };
    }

    // The consumer will be automatically triggered by SQS event source mapping
    // This function is mainly for monitoring
    console.log(`Messages available for processing: ${messageCount}`);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Queue monitoring complete",
        messageCount,
        timestamp: new Date().toISOString(),
      }),
    };
  } catch (error) {
    console.error("Queue monitoring failed:", error);
    throw error;
  }
};
