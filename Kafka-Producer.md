// TODO: Layout and formatting is pending. Information taken from (http://kafka.apache.org/27/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html)

The producer consists of a pool of buffer space that holds records that haven't yet been transmitted to the server as well as a background I/O thread that is responsible for turning these records into requests and transmitting them to the cluster. Failure to close the producer after use will leak these resources.


The send() method is asynchronous. When called, it **adds the record to a buffer of pending record**. This allows the producer to batch together individual records for efficiency.
The producer **maintains buffers of unsent records** for each partition. These buffers are of a size specified by the `batch.size` config. Making this larger can result in more batching, but requires more memory (since we will generally have one of these buffers for each active partition).
batching is directly proportional to memory requirement.

By default a buffer is available to send immediately even if there is additional unused space in the buffer. However if you want to reduce the number of requests you can set `linger.ms` to something greater than 0. This will instruct the producer to wait up to that number of milliseconds before sending a request in hope that more records will arrive to fill up the same batch. This is analogous to Nagle's algorithm in TCP. Setting this to something larger than 0 can lead to fewer, more **efficient requests when not under maximal load at the cost of a small amount of latency**.

The `buffer.memory` controls the total amount of memory available to the producer for buffering. **If records are sent faster than they can be transmitted to the server then this buffer space will be exhausted. When the buffer space is exhausted additional send calls will block. The threshold for time to block is determined by `max.block.ms` after which it throws a TimeoutException.**

The `key.serializer` and `value.serializer` instruct how to turn the key and value objects the user provides with their ProducerRecord into bytes. You can use the included ByteArraySerializer or StringSerializer for simple string or byte types.

From Kafka 0.11, the KafkaProducer supports two additional modes: the **idempotent producer** and the **transactional producer**. 
Idempotent producer - strengthens Kafka's delivery semantics from at least once to exactly once delivery. In particular producer retries will no longer introduce duplicates. 
Transactional producer - allows an application to send messages to multiple partitions (and topics!) atomically.

To enable idempotence, the `enable.idempotence` configuration must be set to true. If set, the `retries` config will default to **Integer.MAX_VALUE** and the `acks` config will default to **all**. There are no API changes for the idempotent producer, so existing applications will not need to be modified to take advantage of this feature.

To take advantage of the idempotent producer, it is imperative to avoid application level re-sends since these cannot be de-duplicated. As such, if an application enables idempotence, it is recommended to leave the retries config unset, as it will be defaulted to Integer.MAX_VALUE. Additionally, if a send(ProducerRecord) returns an error even with infinite retries (for instance if the message expires in the buffer before being sent), then it is recommended to shut down the producer and check the contents of the last produced message to ensure that it is not duplicated. Finally, the producer can only guarantee idempotence for messages sent within a single session.

To use the transactional producer and the attendant APIs, you must set the `transactional.id` configuration property. If the transactional.id is set, idempotence is automatically enabled along with the producer configs which idempotence depends on. Further, topics which are included in transactions should be configured for durability. In particular, the `replication.factor` should be at least 3, and the `min.insync.replicas` for these topics should be set to 2. Finally, in order for **transactional guarantees to be realized from end-to-end, the consumers must be configured to read only committed messages as well**.

All messages sent between the beginTransaction() and commitTransaction() calls will be part of a single transaction. When the transactional.id is specified, all messages sent by the producer must be part of a transaction.

