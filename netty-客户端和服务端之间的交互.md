# netty客户端和服务端交互过程
- nio简介
- netty线程模型简介
- client与server交互过程

## nio简介
Java NIO是由以下几个核心部分组成
- channel
- buffer
- selector

nio和io区别主要为以下三个方面：
- io基于流，而nio基于buffer
- io是阻塞的，nio是非阻塞的
- io没有selector概念，nio有

nio实现非阻塞过程
1. 通过Selector.open()打开一个Selector
2. 将Channel注册到Selector中，并设置需要监听的事件
3. 重复以下过程：
    - 调用select()方法
    - 调用select.selectedKeys()
    - 迭代每个selected key：
      1. 从selectd key中获取对应的channel信息
      2. 若有IO事件就绪，则根据相应事件类型进行处理
      3. 删除已经处理过的key

## netty线程模型简介
netty是Reactor线程模型的一个实现，Reactor模型主要分为三种：
* 单线程模型
* 多线程模型
* 主从多线程模型

##### 单线程模型
![](https://github.com/hr1234567/netty/blob/master/%E5%8D%95%E7%BA%BF%E7%A8%8B%E6%A8%A1%E5%9E%8B.jpg)
单线程模型即acceptor处理handler处理都在一个线程中处理，缺点显而易见，当某个handler阻塞后，其他所有client的handler都得不到执行，acceptor也被阻塞，服务将不可用

##### 多线程模型
![](https://github.com/hr1234567/netty/blob/master/%E5%A4%9A%E7%BA%BF%E7%A8%8B%E6%A8%A1%E5%9E%8B.jpg)
多线程模型和单线程模型区别即：acceptor单独一个线程用于处理监听客户端TCP连接请求，而客户端连接的io操作则有一个NIO线程池负责

##### 主从线程模型
![](https://github.com/hr1234567/netty/blob/master/%E4%B8%BB%E4%BB%8E%E7%BA%BF%E7%A8%8B%E6%A8%A1%E5%9E%8B.jpg)
当服务器需要处理大量连接请求时，单线程的acceptor可能会成为瓶颈，因此将连接请求也用线程池来处理的思想应运而生，这就是主从线程模型

##### netty线程模型
netty可支持reactor所有线程模型，实现参考服务引导类ServerBootstrap

## client与server交互过程
以server端线程模型为reactor模型为例，先看下server端初始化过程
```
EventLoopGroup bossGroup = new NioEventLoopGroup();
EventLoopGroup workerGroup = new NioEventLoopGroup();
ServerBootstrap b = new ServerBootstrap();
			b.group(bossGroup, workerGroup)
			.channel(NioServerSocketChannel.class)
			.option(ChannelOption.SO_BACKLOG, 1024)
			.childHandler(new ChildChannelHandler());
//绑定端口，同步等待成功
ChannelFuture f = b.bind(port).sync();
//等待服务端监听端口关闭
f.channel().closeFuture().sync();
```
其中bossGroup、workerGroup均为NioEventLoopGroup(netty的nio线程组)，bossgroup用于接收客户端请求，workerGroup用于处理IO相关读写操作、系统task、定时task等。
bossGroup线程职责：
1. 接收客户端tcp连接，初始化Channel参数
2. 将链路状态变更时间通知给ChannelPipeline
workerGroup线程职责：
1. 异步读取客户端的数据报，发送读事件到ChannelPipeline
2. 异步发送消息，并调用ChannelPipeline的消息发送接口
3. 执行系统调用task
4. 执行定时任务task

(ServerBootstrap初始化线程模型过程待续)
先看下NioEventLoop线程的run方法：

```
    protected void run() {
        for (;;) {
            try {
                switch (selectStrategy.calculateStrategy(selectNowSupplier, hasTasks())) {
                    case SelectStrategy.CONTINUE:
                        continue;
                    case SelectStrategy.SELECT:
                        select(wakenUp.getAndSet(false));
                        if (wakenUp.get()) {
                            selector.wakeup();
                        }
                    default:
                        // fallthrough
                }

                cancelledKeys = 0;
                needsToSelectAgain = false;
                final int ioRatio = this.ioRatio;
                if (ioRatio == 100) {
                    processSelectedKeys();
                    runAllTasks();
                } else {
                    final long ioStartTime = System.nanoTime();

                    processSelectedKeys();

                    final long ioTime = System.nanoTime() - ioStartTime;
                    runAllTasks(ioTime * (100 - ioRatio) / ioRatio);
                }

                if (isShuttingDown()) {
                    closeAll();
                    if (confirmShutdown()) {
                        break;
                    }
                }
            } catch (Throwable t) {
                logger.warn("Unexpected exception in the selector loop.", t);

                // Prevent possible consecutive immediate failures that lead to
                // excessive CPU consumption.
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    // Ignore.
                }
            }
        }
    }
```
这里的死循环即对应于Nio通信的第三步不断检查Selector过程，当有事件过来时，select方法会触发Selector的选择操作，如果有准备就绪的Channel，则返回就绪Channel集合，否则返回0。
未完待续。。。



