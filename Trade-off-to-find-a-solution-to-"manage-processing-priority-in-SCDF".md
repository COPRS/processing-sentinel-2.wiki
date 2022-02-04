# Context

This discussion aims at evaluating different solutions to manage processing priority in SCDF, in order to reach a trade-off between several deciding factors.

A document (ADD COPRS-DD-ADST-001066458 issue 2.0 draft A) is provided, that lists 4 possible solutions to be analyzed:

> Architecture need : manage message priority to reduce timeliness and optimise resource consumption.
>
> On the SCDF chain each processor will often receive events on different topics (corresponding to a given  priority).
> Even though there is no requirement to comply with timeliness, the RS must manage priority functionality. In this case, there are several solution:
> 1. Each processor SCDF manages the function itself by looking to each queue following the priority order.
> 2. Another processor is connected to the prioritized queues, when the lag of one partition is null, it will choose the next element to push by reading input queues. This
     > solution has got several input queues and a single output queue. An additional component is created and factorize
     > the pattern for all SCDF chain that need priority management.
> 3. Use of Kafka stream to select the next element (cf. https://stackoverflow.com/questions/30655361/does-kafka-support-priority-for-topic-or-message)
> 4. Bucket priority pattern. This pattern addresses the prioritization problem by creating abstractions over given topic partitions called buckets.
     > The buckets may contain one or more partitions. The priority of the bucket directly depends on the number of partitions falling under that bucket.
     > Higher the number of partitions, the higher the priority of the bucket. (Cf. https://udayabharathi.medium.com/message-prioritization-in-kafka-105f712dcf8a)

# Proposed solutions

The main deciding factor is whether to dedicate consumers exclusively to each priority, which has a significant impact on resource consumption, 
although it may be mitigated through dynamic scaling. Therefore, we'll categorize solutions into two categories, according to this main factor.


## Shared consumers

### Brute force (1)

Kafka configuration:

- 1 kafka topic for each priority, e.g. "high", "medium" and "low".  
  Equal number of partitions in each topic.  
  As many partitions as required for scalability.

Principle:

1. Producers send messages to the appropriate priority topic according to business needs.
2. Consumers query all topics in descending order of priority, and process the first messages found.  
   As long as there are messages in higher priority topics, lower priority messages are not processed (mitigated through scaling).

Implementation:

- Library for consumers

References:

- https://udayabharathi.medium.com/message-prioritization-in-kafka-105f712dcf8a
- https://stackoverflow.com/a/69974142/9533788 for basic code
- https://github.com/flipkart-incubator/priority-kafka-client for outdated smarter use

### Re-Sequencing (2)

Kafka configuration:

- 1 kafka topic for each priority, e.g. "high", "medium" and "low".
- 1 unique intermediate kafka topic.  
  As many partitions as required for processing scalability.

Principle:

1. Producers send messages to the appropriate priority topic according to business needs.
2. Topics are read by a custom component that re-sequences and publish messages to the intermediate topic.  
   Settings include number of message and time limit (e.g. 100 messages and 5000ms).
3. Consumers read message from the intermediate topic, with no knowledge of priority.

Implementation:

1. Additional component for re-sequencing (optional use of an external library such as Apache Camel Resequence)

References:

- https://udayabharathi.medium.com/message-prioritization-in-kafka-105f712dcf8a
- https://camel.apache.org/components/3.7.x/eips/resequence-eip.html
- https://camel.apache.org/components/next/kafka-component.html

### Kafka Streams (3)

Kafka Streams provides tools to work with messages, that could allow to implement either of the previous solutions.  
But as such it does not provide any solution to the problem at hand regarding priority handling.

References:

- https://stackoverflow.com/questions/30655361/does-kafka-support-priority-for-topic-or-message

QUESTION: Message carries priority Query messages for this priority ?  
https://kafka.apache.org/21/documentation/streams/core-concepts#streams_out_of_ordering    
https://kafka.apache.org/10/documentation/streams/developer-guide/interactive-queries.html

## Dedicated consumers

### Single topic (4)

Kafka configuration:

- 1 unique topic  
  Multiple partitions, at least 1 for each priority. More partitions dedicated to higher priority.

Principle:

1. Partitions are logically grouped into priority buckets.
2. Message keys are defined for each priority (e.g. "high", "medium", "low").
3. A library for both producer and consumer matches priority keys with partition buckets.
4. Producers send messages using appropriate key according to business needs.
5. Consumers are configured to read messages from a single bucket. At least 1 consumer is required per bucket.

Implementation:

1. Library for producers and consumers.
2. Fine grained configuration (bucket sizing, partition allocation)

References:

- https://www.confluent.io/blog/prioritize-messages-in-kafka/
- https://github.com/riferrei/bucket-priority-pattern

### Multiple topics (5)

Kafka configuration:

- 1 kafka topic for each priority, e.g. "high", "medium" and "low".  
  As many partitions per topic as potential consumers for that priority (max. scaling).

Principle:

1. Producers send messages to the appropriate priority topic according to business needs.
2. Consumers are configured to read messages from a single topic.  
   Consumers process messages with no knowledge of priority.

Implementation:

- No additional code

References:

- https://stackoverflow.com/a/66013251/9533788

# Analysis

Criteria:

+ Guaranteed Priority : whether high priority messages will be processed immediately if there's no high priority message currently processed. This requires consumers dedicated to
  high priority. Otherwise, high priority messages will potentially have to wait for low priority jobs to complete.
+ Guaranteed Processing : whether all messages will be eventually processed, regardless of priority.
+ Resource optimization : whether consumers are fully utilized or not
+ Easy Scalability : how difficult or complicated it is to scale the solution
+ No message lag : whether the priority mechanism may induce some lag in message delivery and processing
+ No consumer library
+ No producer library
+ No additional component
+ No development cost : includes shared library for producer and consumer and/or additional component

Results:

|                         | Brute Force <br>(1)  | Re-Sequencing <br>(2) | Dedicated consumers<br>Single topic <br>(4) | Dedicated consumers<br>Multiple topics <br>(5) |
|:-----------------------:|:--------------------:|:---------------------:|:-------------------------------------------:|:----------------------------------------------:|
||
|   Guaranteed Priority   |       &#10008;       |       &#10008;        |                  &#10004;                   |                    &#10004;                    |
|  Guaranteed Processing  | &#10008;<sup>1</sup> |       &#10004;        |                  &#10004;                   |                    &#10004;                    |
|  Resource Optimization  |       &#10004;       |       &#10004;        |            &#10008;<sup>1</sup>             |              &#10008;<sup>1</sup>              |
|    Easy scalability     |       &#10004;       |       &#10004;        |            &#10008;<sup>2</sup>             |                    &#10004;                    |
|     No message lag      |       &#10004;       |       &#10008;        |                  &#10004;                   |                    &#10004;                    |
||
|   No consumer library   |       &#10008;       |       &#10004;        |                  &#10008;                   |                    &#10004;                    |
|   No producer library   |       &#10004;       |       &#10004;        |                  &#10008;                   |                    &#10004;                    |
| No Additional component |       &#10004;       |       &#10008;        |                  &#10004;                   |                    &#10004;                    |
|   No development cost   |       &#10008;       |       &#10008;        |                  &#10008;                   |                    &#10004;                    |

<sup>1</sup> Mitigated by automatic scaling (SCDF and/or autoscaler)  
<sup>2</sup> Potentially requires reconfiguration of all producers and consumers

# Conclusion

The preferred solution is to use dedicated consumers with multiple topics (5), with the following details:
- A minimum of one consumer per priority always running
- Automatic scaling of consumers depending on load for each priority separately
- Fixed number of partitions per topic
- Use SCDF tasks for re-processing

In this way the priority will be guaranteed while keeping overall resource usage to a minimum.