# activemq发送流程
### 本文关注activemq发送过程
1. 同步/异步发送消息的过程
2. 持久化/非持久化发送消息过程
3. 消息堆积时，发送消息过程

### 客户端发送流程

```
messageProducer.send(msg)
```
发送消息后，会调用ActiveMQMessageProducerSupport类的send方法，最终会调用ActiveMQMessageProducer的send方法：

```
public void send(Destination destination, Message message, int deliveryMode, int priority, long timeToLive, AsyncCallback onComplete) throws JMSException {
        checkClosed();
        if (destination == null) {
            if (info.getDestination() == null) {
                throw new UnsupportedOperationException("A destination must be specified.");
            }
            throw new InvalidDestinationException("Don't understand null destinations");
        }

        ActiveMQDestination dest;
        if (destination.equals(info.getDestination())) {
            dest = (ActiveMQDestination)destination;
        } else if (info.getDestination() == null) {
            dest = ActiveMQDestination.transform(destination);
        } else {
            throw new UnsupportedOperationException("This producer can only send messages to: " + this.info.getDestination().getPhysicalName());
        }
        if (dest == null) {
            throw new JMSException("No destination specified");
        }

        if (transformer != null) {
            Message transformedMessage = transformer.producerTransform(session, this, message);
            if (transformedMessage != null) {
                message = transformedMessage;
            }
        }
        if (producerWindow != null) {
            try {
                producerWindow.waitForSpace();
            } catch (InterruptedException e) {
                throw new JMSException("Send aborted due to thread interrupt.");
            }
        }

        this.session.send(this, dest, message, deliveryMode, priority, timeToLive, producerWindow, sendTimeout, onComplete);

        stats.onMessage();
```

中间会有判断是否是事务等过程，暂不考虑，直接来到this.session.send方法：

```
protected void send(ActiveMQMessageProducer producer, ActiveMQDestination destination, Message message, int deliveryMode, int priority, long timeToLive,
                        MemoryUsage producerWindow, int sendTimeout, AsyncCallback onComplete) throws JMSException {
        //检查session是否关闭
        checkClosed();
        //检查是否是临时目录且是否已删除
        if (destination.isTemporary() && connection.isDeleted(destination)) {
            throw new InvalidDestinationException("Cannot publish to a deleted Destination: " + destination);
        }
        synchronized (sendMutex) {
            // tell the Broker we are about to start a new transaction
            doStartTransaction();
            TransactionId txid = transactionContext.getTransactionId();
            long sequenceNumber = producer.getMessageSequence();

            //Set the "JMS" header fields on the original message, see 1.1 spec section 3.4.11
            message.setJMSDeliveryMode(deliveryMode);
            long expiration = 0L;
            if (!producer.getDisableMessageTimestamp()) {
                long timeStamp = System.currentTimeMillis();
                message.setJMSTimestamp(timeStamp);
                //更新存活时间，默认timeToLive为0
                if (timeToLive > 0) {
                    expiration = timeToLive + timeStamp;
                }
            }
            message.setJMSExpiration(expiration);
            message.setJMSPriority(priority);
            message.setJMSRedelivered(false);

            // transform to our own message format here
            ActiveMQMessage msg = ActiveMQMessageTransformation.transformMessage(message, connection);
            msg.setDestination(destination);
            msg.setMessageId(new MessageId(producer.getProducerInfo().getProducerId(), sequenceNumber));

            // Set the message id.
            if (msg != message) {
                message.setJMSMessageID(msg.getMessageId().toString());
                // Make sure the JMS destination is set on the foreign messages too.
                message.setJMSDestination(destination);
            }
            //clear the brokerPath in case we are re-sending this message
            msg.setBrokerPath(null);

            msg.setTransactionId(txid);
            if (connection.isCopyMessageOnSend()) {
                msg = (ActiveMQMessage)msg.copy();
            }
            msg.setConnection(connection);
            msg.onSend();
            msg.setProducerId(msg.getMessageId().getProducerId());
            if (LOG.isTraceEnabled()) {
                LOG.trace(getSessionId() + " sending message: " + msg);
            }
            if (onComplete==null && sendTimeout <= 0 && !msg.isResponseRequired() && !connection.isAlwaysSyncSend() && (!msg.isPersistent() || connection.isUseAsyncSend() || txid != null)) {
                this.connection.asyncSendPacket(msg);
                if (producerWindow != null) {
                    // Since we defer lots of the marshaling till we hit the
                    // wire, this might not
                    // provide and accurate size. We may change over to doing
                    // more aggressive marshaling,
                    // to get more accurate sizes.. this is more important once
                    // users start using producer window
                    // flow control.
                    int size = msg.getSize();
                    producerWindow.increaseUsage(size);
                }
            } else {
                if (sendTimeout > 0 && onComplete==null) {
                    this.connection.syncSendPacket(msg,sendTimeout);
                }else {
                    this.connection.syncSendPacket(msg, onComplete);
                }
            }

        }
    }
```
重点看下同步/异步发送的判断逻辑：

```
if (onComplete==null && sendTimeout <= 0 && !msg.isResponseRequired() && !connection.isAlwaysSyncSend() && (!msg.isPersistent() || connection.isUseAsyncSend() || txid != null))
```
异步发送满足的条件为：
1. 回调函数为null；
2. 发送超时时间小于等于0；
3. 消息不需要回复；
4. alwaysSyncSend属性为false；
5. 消息非持久化或useAsyncSend或txid不为null至少一项为真。

同步发送时，调用ActiveMQConnection的syncSendPacket方法：

```
public void syncSendPacket(final Command command, final AsyncCallback onComplete) throws JMSException {
        if(onComplete==null) {
            syncSendPacket(command);
        } else {
            //...
        }
    }
```
最后会调用syncSendPacket方法,并通过底层transport将消息发送到broker端。

```
public Response syncSendPacket(Command command, int timeout) throws JMSException {
        if (isClosed()) {
            throw new ConnectionClosedException();
        } else {

            try {
                Response response = (Response)(timeout > 0
                        ? this.transport.request(command, timeout)
                        : this.transport.request(command));
                if (response.isException()) {
                    //...
                }
                return response;
            } catch (IOException e) {
                throw JMSExceptionSupport.create(e);
            }
        }
    }
```
在ResponseCorrelator类的
```
 public Object request(Object command) throws IOException {
        FutureResponse response = asyncRequest(command, null);
        return response.getResult();
    }
```
response.getResult方法中阻塞等待broker端消息入队完毕。

```
public Response getResult() throws IOException {
        boolean hasInterruptPending = Thread.interrupted();
        try {
            return responseSlot.take();
        } catch (InterruptedException e) {
            hasInterruptPending = false;
            throw dealWithInterrupt(e);
        } finally {
            if (hasInterruptPending) {
                Thread.currentThread().interrupt();
            }
        }
    }
```
responseSlot为一个阻塞队列，当broker将消息入队返回后，会将response放入客户端的阻塞队列responseSlot中，这样客户端发送接口才会返回。

异步发送时，调用ActiveMQConnection的asyncSendPacket方法：

```
public void asyncSendPacket(Command command) throws JMSException {
        if (isClosed()) {
            throw new ConnectionClosedException();
        } else {
            doAsyncSendPacket(command);
        }
    }
```
doAsyncSendPacket会调用底层Transport将消息发送到broker后即返回。

### broker发送消息流程
broker会有底层Transport一直监听客户端是否有消息过来，以TcpTransport为例：
有消息时，调用TransportSupport.doConsume方法，该方法会调用transportListener.onCommand，最终经过层层调用，消息会来到Queue.doMessageSend方法：

```
if (store != null && message.isPersistent()) {
                message.getMessageId().setFutureOrSequenceLong(null);
                try {
                    //AMQ-6133 - don't store async if using persistJMSRedelivered
                    //This flag causes a sync update later on dispatch which can cause a race
                    //condition if the original add is processed after the update, which can cause
                    //a duplicate message to be stored
                    if (messages.isCacheEnabled() && !isPersistJMSRedelivered()) {
                        result = store.asyncAddQueueMessage(context, message, isOptimizeStorage());
                        result.addListener(new PendingMarshalUsageTracker(message));
                    } else {
                        store.addMessage(context, message);
                    }
                } catch (Exception e) {
                    // we may have a store in inconsistent state, so reset the cursor
                    // before restarting normal broker operations
                    resetNeeded = true;
                    throw e;
                }
            }
```
如果持久化则走store.addMessage方法，否则不走。
消息入队过程在StoreQueueCursor.tryAddMessageLast中。与持久化消息优先使用永久存储区域不同，非持久化消息在内存堆积后，会转储到temp store区域。

### 事务发送过程
消息以事务发送时：

```
session = connection.createSession(true, Session.AUTO_ACKNOWLEDGE);
session.commit();
```
消息发送过程的源码就不贴了，直接上结论：
启动事务后，可以在事务中发送多条消息。在事务提交前，消息会发送到broker端的"transaction store"区域中(有redo日志，在收到rollback指令后可以进行取消操作)，事务提交后，amq根据是否是持久消息进行处理，并将消息入队。

### 消息流量控制
当消息堆积时，发送消息后，若是异步则需要设置producerWindowSize属性来控制未确认的消息数。若是同步则需要设置producerFlowControl的阀值和可用内存大小，超过阀值发送者则变为慢发送者或是直接失败(systemUsage的sendFailIfNoSpace属性)。
参考[：官网](http://activemq.apache.org/producer-flow-control.html)



