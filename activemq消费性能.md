# activemq消费性能详解
### activemq消息传送机制图
![](https://github.com/hr1234567/netty-study/blob/master/%E6%B6%88%E6%81%AF%E6%B6%88%E8%B4%B9%E8%BF%87%E7%A8%8B.jpg)
### activemq消息接收流程
#### 服务端消息消费过程--推模式
1. 客户端创建消费者后，服务端会创建与客户端消费者一一对应的订阅者(Subcription)；
2. 当队列a中有消息时，服务端会将消息均匀发送给每个订阅者，每个订阅者会调用dispatch方法；如果为同步转发，则阻塞转发线程，直到底层Transport将消息发送到客户端；如果为异步转发则将消息添加到Transport的队列中，并启动线程池负责发送消息；

#### 客户端消息消费过程
1. Connection创建Session后，将Session保存在list中，并在底层开启transport，监听数据;
2. Session创建Consumer后，将Consumer实例添加到list中；同时，Connection也持有一个consumer集合(map)，key为consumerId，value为session引用；
3. 当transport监听到消息后，connection会分拣消息，根据消息中的consumerId，从session列表中获取对应的session实例，然后将消息交付给session进行转发;
4. 当session接收到消息后，会根据消息的consumerId，在本地consumer列表中找到对应的consumer实例；检测session的消息转发方式，如果是同步转发，则直接将消息交给consumer，即调用consumer.dispatch(message),此方法要么调用messageListener.onMessage()，要么将消息添加到本地的unconsumedMessages队列中(唤醒receive)；如果是异步转发，则将消息添加到session级别的队列中并由线程池负责转发；
5. 当consumer接收消息后，调用onMessage或receive方法，消费成功后，则发送ACK指令，服务端接收后会将消息删除。

### 影响消息消费性能的参数
1. asyncDispath
  该参数表示服务端是否使用异步转发，默认为true。
```
Queue queue = new ActiveMQQueue("TEST.QUEUE?consumer.dispatchAsync=false"); 
```
源码可查看Queue(doActualDispatch)、PrefetchSubscription(add、dispatchPending、dispatch、dispatchAsync/dispatchSync）

若是异步转发，则调用dispatchAsync方法，利用线程池进行转发消息。

2. sessionAsyncDispatch

   该参数表示客户端是否进行异步转发，默认为true；异步转发线程为session级别，即同一个session下会依次调用consumer的分发方法。
源码可查看ActiveMQConnection(onCommand)、ActiveMQSession(dispatch)、ActiveMQSessionExecutor(execute、dispatch)、ActiveMQMessageConsumer(dispatch)方法。

3. maxThreadPoolSize

   在sessionAsyncDispatch为true的情况下，会引入一个线程池，线程池的大小默认为1000(参见ActiveMQConnection)，线程池所有session共享
  
4. priority
   消息优先级，默认为0，可按消费者设置：
```
Queue queue = new ActiveMQQueue("TEST.QUEUE?consumer.priority=10"); 
```
优先级越高，服务端会优先将消息发往该消费者，如：有A(优先级4)和B消费者(优先级9),prefetchSize均为10，消息总共有12条，那么服务端会优先将B消费者的pretchSize填满，最终B得10条，A得2条。

5. optimizeAcknowledge/optimizeAcknowledgeTimeOut
 客户端调优参数，optimizeAcknowledge为true表示可开启消息的批量确认，以提高网络传输效率，optimizeAcknowledgeTimeOut数值用来约束ACK最大延迟确认的时间。默认开启，timeout为300
6. prefetchSize
   预读取消息数量，默认为1000条。服务端会在一段时间内，一直发送消息到每个消费者，直到消费者的未确认消息数>=prefetchSize。可配合optimizeAcknowledge/optimizeAcknowledgeTimeOut使用
7. exclusiveConsumer
   排他消费者，有多个consumer同时活跃时只会有一个consumer能够获取消息（仅对queue有效）

