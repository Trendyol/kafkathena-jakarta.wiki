## About The Project

> KafkAthena is an Apache Kafka utility tool for Spring applications. It provides smart consumer and producer configuration, supporting failover scenarios, fixed and exponential retry mechanisms, and multi-clustered bootstrap servers. It is designed to be easy to use and simplifies working with Kafka in Spring applications.
> 

There are many great Kafka configuration libraries; however, we didn't find one that suited our needs so we created this enhanced one.

Here's why:

- Your time should be focused on creating only consumer business. This library solves a Kafka configuration time complexity on your projects.
- Add as a dependency, create consumer/producer configs, create consumer class, and go!

## Features

- Yaml base consumer/producer creating
- Multiple Bootstrap Servers support producers, consumers, and error producers
- Single error/retry topic with header filter key
- Consumer settings with a specific header key
- Specific producer defining on producing errors in consumer
- Fixed an exponential retry support
- Ignored exception list support to ignore exceptions when the consumer has an error
- Custom failover handler functionality when the consumer has an error.
- Micro-level consumer configuration support for Kafka container factor.
- Avro/Proto consumers and producers support
- JDK 17 support
- Spring boot 2.x, 3.x support

## Kafkathena Configurations

- **Kafkathena Yaml Configuration**
```
kafkathena:
  shared-factory-props:
    producer:
	interceptor: com.trendyol.kafkathena.demo.interceptor.KafkaProducerInterceptor
    consumer:
      autoStartup: true
      missingTopicAlertEnable: false
      concurrency: 1
      syncCommitTimeoutSecond: 5
      syncCommit: true
      ackMode: RECORD
      isBatch: false
      interceptor: com.trendyol.kafkathena.demo.interceptor.KafkaConsumerInterceptor
    clusters:
      "confluent":
        servers: localhost:9092
	additional-props:
	  "[prop]": value
      "cluster-2":
	servers: localhost:9092
	additional-props:
	  "[prop]": value
      "cluster-3":
	servers: localhost:9092
	additional-props:
	   "[prop]": value
		
producers:
 default:
   cluster: confluent
      props:
	"[retries]": 10
	"[batch.size]": 5242880
	"[linger.ms]": 100
	"[buffer.memory]": 33554432
	"[key.serializer]": org.apache.kafka.common.serialization.StringSerializer
	"[value.serializer]": org.springframework.kafka.support.serializer.JsonSerializer
	"[acks]": "1"
	"[request.timeout.ms]": 30000
	"[delivery.timeout.ms]": 300500
consumers:
    "consumer-one":
      type: JSON # (AVRO/PROTO/JSON it can be empty)
      topic: kafkathena.topic.one
      factory-bean-name: consumerOneKafkaListenerContainerFactory
      data-class: com.trendyol.kafkathena.demo.model.ConsumerOneMessage
      error-producer-name: default
      cluster: confluent
      filter-header:
        error-producer-filter-key: one-filter
        consumer-filter-key: one-filter
        custom-headers:
	  - key: key_1
	    value: value_1
	ignored-exception-classes:
	   - com.trendyol.exception.DummyException
      failover:
        error-topic: kafkathena.topic.error
        handler-bean-name: defaultConsumerFailoverHandler
      fixed-retry:
        retry-count: 1
        backoff-interval-millis: : 5000 #wait time for retry
      exponential-retry:
        retry-count: : 1
        multiplier: 2
        maxInterval: 5
        backoff-interval-millis: : 1000
      factory-props:
        auto-startup: : true
        missing-topic-alert-enable: : false
        concurrency: 1
        sync-commit-timeout-second: : 5
        sync-commit: : true
        ack-mode: : RECORD
        interceptor-class-path: : com.trendyol.kafkathena.demo.interceptor.KafkaConsumerInterceptor
      props:
	"[bootstrap.servers]": pimkafka
	"[value.deserializer]": org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
	"[spring.deserializer.value.delegate.class]": org.springframework.kafka.support.serializer.JsonDeserializer
	"[key.deserializer]": org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
	"[spring.deserializer.key.delegate.class]": org.apache.kafka.common.serialization.StringDeserializer
	"[spring.json.trusted.packages]": "*"
	"[max.poll.records]": 100
	"[max.poll.interval.ms]": 300000
	"[session.timeout.ms]": 300000
	"[heartbeat.interval.ms]": 3000
	"[enable.auto.commit]": true
	"[auto.offset.reset]": earliest
	"[fetch.max.bytes]": 52428800
	"[fetch.max.wait.ms]": 500
integration-topics:
    "integration-topic-1": integration-topic-1
    "integration-topic-2": integration-topic-2

```
    
- **Shared Factory Props**
    
```
    shared-factory-props:
    	producer:
    	  interceptor: com.trendyol.kafkathena.demo.interceptor.KafkaProducerInterceptor
    	consumer:
    	  autoStartup: true
    	  missingTopicAlertEnable: false
    	  concurrency: 1
    	  syncCommitTimeoutSecond: 5
    	  syncCommit: true
    	  ackMode: RECORD
        isBatch: false
    	  interceptor: com.trendyol.kafkathena.demo.interceptor.KafkaConsumerInterceptor
    	clusters:
      "confluent":
        servers: localhost:9092
    	additionalProps:
    	  "[prop]": value
    
    Producer:
    
    interceptor
    -------------------------------------------------------------------------------------------
    Description:   Use this property to intercept consumers as you want
    Type:	   String
    Default:	   Empty
    Valid Values:  Interceptor class path. (Ex: com.trendyol.kafka.interceptor.ProducerInterceptor)
    Importance:	   low
    
    Consumer: 
    
    auto-startup
    -------------------------------------------------------------------------------------------
    Description:    Use this property to start container factory automatically. 
    Type:	    boolean
    Default:	    true
    Valid Values:   true/false
    Importance:	    medium
    
    missing-topic-alert-enable
    -------------------------------------------------------------------------------------------
    Description:    Use this property if you'd like to raise alert when topic is not exists in container factory 
    Type:	    boolean
    Default:	    true
    Valid Values:   true/false
    Importance:	    medium
    
    concurrency
    -------------------------------------------------------------------------------------------
    Description:    Use this property if you'd like to raise alert when topic is not exists in container factory 
    Type:	    int
    Default:	    1
    Valid Values:   any integer
    Importance:	    medium
    
    **sync-commit
    -------------------------------------------------------------------------------------------
    Description:     Use this property if you'd like to change sync/async commit approach in container factory 
    Type:	     boolean
    Default:	     true
    Valid Values:    true/false
    Importance:	     medium
    
    sync-commit-timeout-second
    -------------------------------------------------------------------------------------------
    Description:     Use this property if you'd like to change sync/async commit timeout seconds in container factory 
    Type:	     Long
    Default:	     5
    Valid Values:    any long
    Importance:	     medium
    
    **ack-mode
    -------------------------------------------------------------------------------------------
    Description:    Use this property to change container factory ack mode. 
    Type:	    String
    Default:	    RECORD
    Valid Values:   RECORD, BATCH, MANUAL, MANUAL_IMMEDIATE, COUNT, COUNT_TIME, TIME
    Importance:	    high
    
    isBatch
    -------------------------------------------------------------------------------------------
    Description:    Use this property to change the container factory as a **Batch** listener. 
    Type:	    Boolean
    Default:	    false
    Valid Values:   true, false
    Importance:	    medium
    
    interceptor
    -------------------------------------------------------------------------------------------
    Description:     Use this property to intercept consumers as you want
    Type:	     String
    Default:	     Empty
    Valid Values:    Interceptor classpath. (Ex: com.trendyol.kafka.interceptor.ConsumerInterceptor)
    Importance:	     low
    
    clusters: confluent
    -------------------------------------------------------------------------------------------
    Description:    Use this property to define cluster names. You can use any name to define your cluster 
    Type:	    String
    Default:	    Empty
    
    clusters: servers
    -------------------------------------------------------------------------------------------
    Description:    Use this property to define cluster bootstrap servers
    Type:	    String
    Default:	    Empty
    
    clusters: additional-props
    -------------------------------------------------------------------------------------------
    Description:    Use this property to define cluster additional props
    Type:	    Map
    Default:        Empty
    
```
    
- **Producer Configurations**
    
```
     producers:
    	cluster: cluster-1
        default:
          props:
    	    "[retries]": 10
    	    "[batch.size]": 5242880
    	    "[linger.ms]": 100
    	    "[buffer.memory]": 33554432
    	    "[key.serializer]": org.apache.kafka.common.serialization.StringSerializer
    	    "[value.serializer]": org.springframework.kafka.support.serializer.JsonSerializer
    	    "[acks]": "1"
    	    "[request.timeout.ms]": 30000
    	    "[delivery.timeout.ms]": 300500
    
    producers
    -------------------------------------------------------------------------------------------
    Description:    Use this property to define producers
    Type:	    Map
    Default:	    Empty
    Importance:	    high
    
    cluster
    -------------------------------------------------------------------------------------------
    Description:    Definition of the cluster of producer that you already defined in shared-factory-props**
    Type:	    String
    Default:	    Empty
    Valid Values:   any string
    Importance:	    high
    
    default
    -------------------------------------------------------------------------------------------
    Description:    This is an example keyword as producer name. Set this property as yourself.
    Type:	    String
    Default:	    Empty
    Valid Values:   any string
    Importance:	    high
    
    props
    -------------------------------------------------------------------------------------------**
    Description:    Use this property to define producer properties for kafka. It always consists kafka specific properties.
    Type:	    Map
    Default:	    kafkathena default properties
    Valid Values:   Map of Properties
    Importance:	    high
```
    
- **General Consumer Configurations**
    
```
    consumers:
      "consumer-1":
        **type: JSON # (AVRO/PROTO/JSON it can be empty)
        topic: kafkathena.topic.one
        factory-bean-name: consumerOneKafkaListenerContainerFactory
        data-class: com.trendyol.kafkathena.demo.model**.ConsumerOneMessage
        **error-producer-name: default
    
    consumers
    -------------------------------------------------------------------------------------------
    Description:   Kafkathena consumer definitions
    Type:	   Map<String, KSConsumer>
    Default:       NONE
    Valid Values:	
    Importance:	   high
    
    **"consumer-one"
    -------------------------------------------------------------------------------------------**
    Description: ****Kafkathena consumer definition
    Type:	String
    Default: NONE
    Valid Values:	
    Importance:	high
    
    type
    -------------------------------------------------------------------------------------------**
    Description: ****Consumer Deserializer Type
    Type:	Uppercase String(Can be empty)
    Default: JSON
    Valid Values:	JSON/AVRO/PROTOBUF
    Importance:	low
    
    **topic
    -------------------------------------------------------------------------------------------**
    Description: ****Topic of consumer subscribing
    Type:	String
    Default:	Empty
    Valid Values:	topic name as like any string
    Importance:	high
    
    **factory-bean-name
    -------------------------------------------------------------------------------------------**
    Description: ****Consumer Factory Bean Name. Kafkathena will use that property while creating consumer factory in spring context
    Type:	String
    Default:	NONE
    Valid Values:	any string
    Importance:	high
    
    **data-class
    -------------------------------------------------------------------------------------------**
    Description: ****Payload data class of listener.
    Type:	String
    Default:	NONE
    Valid Values:	any class path string
    Importance:	high
    
    **error-producer-name
    -------------------------------------------------------------------------------------------**
    Description: ****Error producer name of consumer factory. You must set this property from one of producer as you already defined in producers section
    Type:	String
    Default:	NONE
    Valid Values:	any string
    Importance:	medium
    ```
    
- **Consumer Specific Factory Configurations**
    
    ```yaml
    consumers:
      "consumer-one":
        **factory-props:
          auto-startup: : true
          missing-topic-alert-enable: : false
          concurrency: 1
          sync-commit-timeout-second: : 5
          sync-commit: : true
          ack-mode: : RECORD
          interceptor: : com.trendyol.kafkathena.demo.interceptor.KafkaConsumerInterceptor**
    
    **factory-props
    -------------------------------------------------------------------------------------------**
    Description: ****Consumer specifig factory props as defined in above section. You can override any factory prop at this section.
    Type:	Class
    Default:	Kafkathena shared factory props
    Valid Values:	
    Importance:	medium
    ```
    
- **Consumer Filter Configurations**
    
    ```yaml
    consumers:
      "consumer-one":
        **filter-header:
          error-producer-filter-key: one-filter
          consumer-filter-key: one-filter
    			custom-headers:
    				- key: key_1
    					value: val_2
    			ignored-exception-classes:
    				- com.trendyol.exception.DummyException
        
    error-producer-filter-key
    -------------------------------------------------------------------------------------------**
    Description: ****Define error filter key to classify error from consumer.
    Type:	String
    Default: EMPTY
    Valid Values:	
    Importance:	medium
    
    **consumer-filter-key
    -------------------------------------------------------------------------------------------**
    Description: ****Define this property if you want to filter payload while consuming
    Type:	String
    Default: NONE
    Valid Values:	
    Importance:	medium
    
    **ignored-exception-classes
    -------------------------------------------------------------------------------------------**
    Description: ****If you want to ignore exception throw when has an error on consumer, you can define ignored exceptions on this section.
    Type:	List of String
    Default: EMPTY
    Valid Values:	any string array as class path
    Importance:	low
    
    **custom-headers
    -------------------------------------------------------------------------------------------**
    Description: **If you want to set any header key/value while you producing message to error topic**
    Type:	List of Key/Value map
    Default: EMPTY
    Importance:	low
    ```
    
- **Consumer Failover Configurations**
    
    ```yaml
    consumers:
      "[consumer-one]":
        **failover:
          error-topic: kafkathena.topic.error
          handler-bean-name: defaultConsumerFailoverHandler
    			ignored-exception-classes:
    				- com.trendyol.IgnoredException
    
    error-topic
    -------------------------------------------------------------------------------------------**
    Description: ****Error topic of consumer
    Type:	String
    Default: NONE
    Valid Values:	
    Importance:	high
    
    **handler-bean-name
    -------------------------------------------------------------------------------------------**
    Description: **Custom implementation of kafkathena style, you can customize error handling when consuming data.** 
    Type:	FailoverHandler implemented bean name
    Default: NONE
    Valid Values:	? implements **FailoverHandler**
    Importance:	high
    
    **ignored-exception-classes
    -------------------------------------------------------------------------------------------**
    Description: **Sometimes you want to ignore throwing exception in listener. If you define ignore-exception-classes, Kafkathena will be ignored
    no retry this exceptions.**
    Type:	List of ClassPath String.
    Default: NONE
    Importance:	high
    
    ****
    ```
    
- **Consumer Retry Configurations**
    
    ```yaml
    consumers:
      "consumer-one":
        **fixed-retry:
          retry-count: 1
          backoff-interval-millis: : 5000 #wait time for retry
        exponential-retry:
          retry-count: : 1
          multiplier: 2
          maxInterval: 5
          backoff-interval-millis: : 1000
    
    fixed-retry:
    -------------------------------------------------------------------------------------------**
    Description: **Kafkathena retry mechanism such that fixed approach**
    Type:	Class
    Default: NONE
    Valid Values:	
    Importance:	medium
    
    **fixed-retry: retry-count
    -------------------------------------------------------------------------------------------**
    Description: ****Retry count of fixed retry
    Type:	Integer
    Default: 0
    Valid Values:	
    Importance:	high
    
    **fixed-retry: backoff-interval-millis
    -------------------------------------------------------------------------------------------**
    Description: ****Backoff interval milliseconds between two retry. 
    Type:	Millisecond
    Default: 
    Valid Values:	any integer
    Importance:	high
    
    **exponential-retry: retry-count
    -------------------------------------------------------------------------------------------**
    Description: ****Retry count of exponential retry
    Type:	Integer
    Default:	
    Valid Values:	any integer
    Importance:	high
    
    **exponential-retry: multiplier
    -------------------------------------------------------------------------------------------**
    Description: ****A multiplier which is used to determine exponential time set to socket for every retry attempt.
    Type:	Integer
    Default:	
    Valid Values:	any integer
    Importance:	high
    
    **exponential-retry: maxInterval
    -------------------------------------------------------------------------------------------**
    Description: ****Setter for maximum back off period
    Type:	Integer
    Default:	
    Valid Values:	any integer
    Importance:	high
    
    **exponential-retry: backoff-interval-millis
    -------------------------------------------------------------------------------------------**
    Description: ****Backoff interval milliseconds between two retry. 
    Type:	Integer
    Default:	
    Valid Values:	any integer
    Importance:	high
    
    ```
    
- **Integration Topics**
    
    ```yaml
    **integration-topics:
      "integration-topic-1": integration-topic-1
      "integration-topic-2": integration-topic-2
    
    integration-topics
    -------------------------------------------------------------------------------------------**
    Description:  Use this section to define integrated topics. For instance, if you send data any external topic, you can define it at here.
    Type:	  Map of <String, String>
    Default:	
    Valid Values:	
    Importance:	  medium
    ```
    

### **Installation**

Copy and paste this inside your `pom.xml` `dependencies` block.

```yaml
<!-- Spring Boot 3.x Supported Version -->
<dependency>
  <groupId>com.trendyol</groupId>
  <artifactId>kafkathena-jakarta</artifactId>
  <version>1.0.0</version>
</dependency>
```

```yaml
<!-- Spring Boot 2.x Supported Version -->
<dependency>
  <groupId>com.trendyol</groupId>
  <artifactId>kafkathena</artifactId>
  <version>1.0.0</version>
</dependency>
```

Reference Link

[Kafkathen Package Registry](https://gitlab.trendyol.com/groups/seller/-/packages/?type=&orderBy=created_at&sort=desc&search%5B%5D=kafkathena&search%5B%5D=)