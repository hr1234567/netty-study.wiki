- 1 ChannelPipeline怎么初始化的？和Channel什么关系？
- 2 ChannelHandler怎么加入ChannelPipeline？
- 3 ChannelHandler在ChannelPipeline中怎么工作的？


 首先，从第一个问题开始，调用ServerBootstrap的bind方法后，调用栈如下：
![](https://github.com/hr1234567/netty-study/blob/master/pipeline%E5%88%9D%E5%A7%8B%E5%8C%96%E6%A0%88.jpg)
绑定端口时，会先触发初始化：

```
final ChannelFuture initAndRegister() {
        Channel channel = null;
        try {
            channel = channelFactory.newChannel();
            init(channel);
        } catch (Throwable t) {
            if (channel != null) {
                // channel can be null if newChannel crashed (eg SocketException("too many open files"))
                channel.unsafe().closeForcibly();
            }
        }
        ChannelFuture regFuture = config().group().register(channel);
        if (regFuture.cause() != null) {
            if (channel.isRegistered()) {
                channel.close();
            } else {
                channel.unsafe().closeForcibly();
            }
        }
        return regFuture;
    }
```
 channelFactory.newChannel()表示初始化生成channel，channelFactory为引导类ServerBootstrap绑定的NioServerSocketChannel.class生成的实例。最终会调用AbstractChannel的实例化方法：
 
```
protected AbstractChannel(Channel parent) {
        this.parent = parent;
        id = newId();
        unsafe = newUnsafe();
        //最终生成DefaultChannelPipeline并作为channel对象的一个属性
        pipeline = newChannelPipeline();
    }
```
下面我们再看看DefaultChannelPipeline属性

```
    //head和tail都是handler上下文
    final AbstractChannelHandlerContext head;
    final AbstractChannelHandlerContext tail;
    //当前pipeline所属的channel
    private final Channel channel;
    //保存channel io返回结果
    private final ChannelFuture succeededFuture;
    private final VoidChannelPromise voidPromise;
    private final boolean touch = ResourceLeakDetector.isEnabled();

    private Map<EventExecutorGroup, EventExecutor> childExecutors;
    private MessageSizeEstimator.Handle estimatorHandle;
    private boolean firstRegistration = true;
    
```
DefaultChannelPipeline初始化方法如下：

```
protected DefaultChannelPipeline(Channel channel) {
        //检查channel是否为空
        this.channel = ObjectUtil.checkNotNull(channel, "channel");
        //初始化future和promise
        succeededFuture = new SucceededChannelFuture(channel, null);
        voidPromise =  new VoidChannelPromise(channel, true);
        
        tail = new TailContext(this);
        head = new HeadContext(this);

        head.next = tail;
        tail.prev = head;
    }
```
tail和head是handler上下文，tail初始化过程如下：

```
final class TailContext extends AbstractChannelHandlerContext implements ChannelInboundHandler {

        TailContext(DefaultChannelPipeline pipeline) {
            super(pipeline, null, TAIL_NAME, true, false);
            setAddComplete();
        }

        @Override
        public ChannelHandler handler() {
            return this;
        }

        @Override
        public void channelRegistered(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void channelUnregistered(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void channelActive(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void handlerRemoved(ChannelHandlerContext ctx) throws Exception { }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            // This may not be a configuration error and so don't log anything.
            // The event may be superfluous for the current pipeline configuration.
            ReferenceCountUtil.release(evt);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
            onUnhandledInboundException(cause);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            onUnhandledInboundMessage(msg);
        }

        @Override
        public void channelReadComplete(ChannelHandlerContext ctx) throws Exception { }
    }
```
tail将最终包含一个inboundhandler，也是最后一个处理的handler，如果最终处理数据的是tail，则直接丢弃数据。
head实现inboundhandler和outboundhandler。
最终handler的调用方式是：
（1）对于已经读取的数据需要处理，将会从head开始向下遍历，找到第一个inboundhandler，然后将数据保存到它的buffer，然后由它来处理。
（2）对于需要进行对外的操作，那么将会从tail开始，向上遍历，找到第一个outboundhandler，然后由它来处理。

在使用Handler的过程中，需要注意：
- 1、ChannelInboundHandler之间的传递，通过调用 ctx.fireChannelRead(msg) 实现；调用ctx.write(msg) 将传递到ChannelOutboundHandler。
- 2、ctx.write()方法执行后，需要调用flush()方法才能令它立即执行。
- 3、ChannelOutboundHandler 在注册的时候需要放在最后一个ChannelInboundHandler之前，否则将无法传递到ChannelOutboundHandler。

handler之间是怎么传递数据的，顺序是怎么样的？

未完待续。。。

	