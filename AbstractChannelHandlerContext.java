/*      */ package rapygames.libs.io.netty.channel;
/*      */ 
/*      */ import java.net.SocketAddress;
/*      */ import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
/*      */ import rapygames.libs.io.netty.buffer.ByteBufAllocator;
/*      */ import rapygames.libs.io.netty.util.Attribute;
/*      */ import rapygames.libs.io.netty.util.AttributeKey;
/*      */ import rapygames.libs.io.netty.util.ReferenceCountUtil;
/*      */ import rapygames.libs.io.netty.util.ResourceLeakHint;
/*      */ import rapygames.libs.io.netty.util.concurrent.AbstractEventExecutor;
/*      */ import rapygames.libs.io.netty.util.concurrent.EventExecutor;
/*      */ import rapygames.libs.io.netty.util.internal.ObjectPool;
/*      */ import rapygames.libs.io.netty.util.internal.ObjectUtil;
/*      */ import rapygames.libs.io.netty.util.internal.PromiseNotificationUtil;
/*      */ import rapygames.libs.io.netty.util.internal.StringUtil;
/*      */ import rapygames.libs.io.netty.util.internal.SystemPropertyUtil;
/*      */ import rapygames.libs.io.netty.util.internal.ThrowableUtil;
/*      */ import rapygames.libs.io.netty.util.internal.logging.InternalLogger;
/*      */ import rapygames.libs.io.netty.util.internal.logging.InternalLoggerFactory;
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ abstract class AbstractChannelHandlerContext
/*      */   implements ChannelHandlerContext, ResourceLeakHint
/*      */ {
/*   63 */   private static final InternalLogger logger = InternalLoggerFactory.getInstance(AbstractChannelHandlerContext.class);
/*      */   
/*      */   volatile AbstractChannelHandlerContext next;
/*      */   
/*      */   volatile AbstractChannelHandlerContext prev;
/*   68 */   private static final AtomicIntegerFieldUpdater<AbstractChannelHandlerContext> HANDLER_STATE_UPDATER = AtomicIntegerFieldUpdater.newUpdater(AbstractChannelHandlerContext.class, "handlerState");
/*      */ 
/*      */   
/*      */   private static final int ADD_PENDING = 1;
/*      */ 
/*      */   
/*      */   private static final int ADD_COMPLETE = 2;
/*      */ 
/*      */   
/*      */   private static final int REMOVE_COMPLETE = 3;
/*      */ 
/*      */   
/*      */   private static final int INIT = 0;
/*      */ 
/*      */   
/*      */   private final DefaultChannelPipeline pipeline;
/*      */ 
/*      */   
/*      */   private final String name;
/*      */ 
/*      */   
/*      */   private final boolean ordered;
/*      */ 
/*      */   
/*      */   private final int executionMask;
/*      */ 
/*      */   
/*      */   final EventExecutor executor;
/*      */ 
/*      */   
/*      */   private ChannelFuture succeededFuture;
/*      */   
/*      */   private Tasks invokeTasks;
/*      */   
/*  102 */   private volatile int handlerState = 0;
/*      */ 
/*      */   
/*      */   AbstractChannelHandlerContext(DefaultChannelPipeline pipeline, EventExecutor executor, String name, Class<? extends ChannelHandler> handlerClass) {
/*  106 */     this.name = (String)ObjectUtil.checkNotNull(name, "name");
/*  107 */     this.pipeline = pipeline;
/*  108 */     this.executor = executor;
/*  109 */     this.executionMask = ChannelHandlerMask.mask(handlerClass);
/*      */     
/*  111 */     this.ordered = (executor == null || executor instanceof rapygames.libs.io.netty.util.concurrent.OrderedEventExecutor);
/*      */   }
/*      */ 
/*      */   
/*      */   public Channel channel() {
/*  116 */     return this.pipeline.channel();
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelPipeline pipeline() {
/*  121 */     return this.pipeline;
/*      */   }
/*      */ 
/*      */   
/*      */   public ByteBufAllocator alloc() {
/*  126 */     return channel().config().getAllocator();
/*      */   }
/*      */ 
/*      */   
/*      */   public EventExecutor executor() {
/*  131 */     if (this.executor == null) {
/*  132 */       return (EventExecutor)channel().eventLoop();
/*      */     }
/*  134 */     return this.executor;
/*      */   }
/*      */ 
/*      */ 
/*      */   
/*      */   public String name() {
/*  140 */     return this.name;
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelRegistered() {
/*  145 */     invokeChannelRegistered(findContextInbound(2));
/*  146 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelRegistered(final AbstractChannelHandlerContext next) {
/*  150 */     EventExecutor executor = next.executor();
/*  151 */     if (executor.inEventLoop()) {
/*  152 */       next.invokeChannelRegistered();
/*      */     } else {
/*  154 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  157 */               next.invokeChannelRegistered();
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelRegistered() {
/*  164 */     if (invokeHandler()) {
/*      */       try {
/*  166 */         ((ChannelInboundHandler)handler()).channelRegistered(this);
/*  167 */       } catch (Throwable t) {
/*  168 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  171 */       fireChannelRegistered();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelUnregistered() {
/*  177 */     invokeChannelUnregistered(findContextInbound(4));
/*  178 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelUnregistered(final AbstractChannelHandlerContext next) {
/*  182 */     EventExecutor executor = next.executor();
/*  183 */     if (executor.inEventLoop()) {
/*  184 */       next.invokeChannelUnregistered();
/*      */     } else {
/*  186 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  189 */               next.invokeChannelUnregistered();
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelUnregistered() {
/*  196 */     if (invokeHandler()) {
/*      */       try {
/*  198 */         ((ChannelInboundHandler)handler()).channelUnregistered(this);
/*  199 */       } catch (Throwable t) {
/*  200 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  203 */       fireChannelUnregistered();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelActive() {
/*  209 */     invokeChannelActive(findContextInbound(8));
/*  210 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelActive(final AbstractChannelHandlerContext next) {
/*  214 */     EventExecutor executor = next.executor();
/*  215 */     if (executor.inEventLoop()) {
/*  216 */       next.invokeChannelActive();
/*      */     } else {
/*  218 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  221 */               next.invokeChannelActive();
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelActive() {
/*  228 */     if (invokeHandler()) {
/*      */       try {
/*  230 */         ((ChannelInboundHandler)handler()).channelActive(this);
/*  231 */       } catch (Throwable t) {
/*  232 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  235 */       fireChannelActive();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelInactive() {
/*  241 */     invokeChannelInactive(findContextInbound(16));
/*  242 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelInactive(final AbstractChannelHandlerContext next) {
/*  246 */     EventExecutor executor = next.executor();
/*  247 */     if (executor.inEventLoop()) {
/*  248 */       next.invokeChannelInactive();
/*      */     } else {
/*  250 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  253 */               next.invokeChannelInactive();
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelInactive() {
/*  260 */     if (invokeHandler()) {
/*      */       try {
/*  262 */         ((ChannelInboundHandler)handler()).channelInactive(this);
/*  263 */       } catch (Throwable t) {
/*  264 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  267 */       fireChannelInactive();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireExceptionCaught(Throwable cause) {
/*  273 */     invokeExceptionCaught(findContextInbound(1), cause);
/*  274 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeExceptionCaught(final AbstractChannelHandlerContext next, final Throwable cause) {
/*  278 */     ObjectUtil.checkNotNull(cause, "cause");
/*  279 */     EventExecutor executor = next.executor();
/*  280 */     if (executor.inEventLoop()) {
/*  281 */       next.invokeExceptionCaught(cause);
/*      */     } else {
/*      */       try {
/*  284 */         executor.execute(new Runnable()
/*      */             {
/*      */               public void run() {
/*  287 */                 next.invokeExceptionCaught(cause);
/*      */               }
/*      */             });
/*  290 */       } catch (Throwable t) {
/*  291 */         if (logger.isWarnEnabled()) {
/*  292 */           logger.warn("Failed to submit an exceptionCaught() event.", t);
/*  293 */           logger.warn("The exceptionCaught() event that was failed to submit was:", cause);
/*      */         } 
/*      */       } 
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeExceptionCaught(Throwable cause) {
/*  300 */     if (invokeHandler()) {
/*      */       try {
/*  302 */         handler().exceptionCaught(this, cause);
/*  303 */       } catch (Throwable error) {
/*  304 */         if (logger.isDebugEnabled()) {
/*  305 */           logger.debug("An exception {}was thrown by a user handler's exceptionCaught() method while handling the following exception:", 
/*      */ 
/*      */ 
/*      */               
/*  309 */               ThrowableUtil.stackTraceToString(error), cause);
/*  310 */         } else if (logger.isWarnEnabled()) {
/*  311 */           logger.warn("An exception '{}' [enable DEBUG level for full stacktrace] was thrown by a user handler's exceptionCaught() method while handling the following exception:", error, cause);
/*      */         }
/*      */       
/*      */       }
/*      */     
/*      */     } else {
/*      */       
/*  318 */       fireExceptionCaught(cause);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireUserEventTriggered(Object event) {
/*  324 */     invokeUserEventTriggered(findContextInbound(128), event);
/*  325 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeUserEventTriggered(final AbstractChannelHandlerContext next, final Object event) {
/*  329 */     ObjectUtil.checkNotNull(event, "event");
/*  330 */     EventExecutor executor = next.executor();
/*  331 */     if (executor.inEventLoop()) {
/*  332 */       next.invokeUserEventTriggered(event);
/*      */     } else {
/*  334 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  337 */               next.invokeUserEventTriggered(event);
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeUserEventTriggered(Object event) {
/*  344 */     if (invokeHandler()) {
/*      */       try {
/*  346 */         ((ChannelInboundHandler)handler()).userEventTriggered(this, event);
/*  347 */       } catch (Throwable t) {
/*  348 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  351 */       fireUserEventTriggered(event);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelRead(Object msg) {
/*  357 */     invokeChannelRead(findContextInbound(32), msg);
/*  358 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelRead(final AbstractChannelHandlerContext next, Object msg) {
/*  362 */     final Object m = next.pipeline.touch(ObjectUtil.checkNotNull(msg, "msg"), next);
/*  363 */     EventExecutor executor = next.executor();
/*  364 */     if (executor.inEventLoop()) {
/*  365 */       next.invokeChannelRead(m);
/*      */     } else {
/*  367 */       executor.execute(new Runnable()
/*      */           {
/*      */             public void run() {
/*  370 */               next.invokeChannelRead(m);
/*      */             }
/*      */           });
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelRead(Object msg) {
/*  377 */     if (invokeHandler()) {
/*      */       try {
/*  379 */         ((ChannelInboundHandler)handler()).channelRead(this, msg);
/*  380 */       } catch (Throwable t) {
/*  381 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  384 */       fireChannelRead(msg);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelReadComplete() {
/*  390 */     invokeChannelReadComplete(findContextInbound(64));
/*  391 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelReadComplete(AbstractChannelHandlerContext next) {
/*  395 */     EventExecutor executor = next.executor();
/*  396 */     if (executor.inEventLoop()) {
/*  397 */       next.invokeChannelReadComplete();
/*      */     } else {
/*  399 */       Tasks tasks = next.invokeTasks;
/*  400 */       if (tasks == null) {
/*  401 */         next.invokeTasks = tasks = new Tasks(next);
/*      */       }
/*  403 */       executor.execute(tasks.invokeChannelReadCompleteTask);
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelReadComplete() {
/*  408 */     if (invokeHandler()) {
/*      */       try {
/*  410 */         ((ChannelInboundHandler)handler()).channelReadComplete(this);
/*  411 */       } catch (Throwable t) {
/*  412 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  415 */       fireChannelReadComplete();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext fireChannelWritabilityChanged() {
/*  421 */     invokeChannelWritabilityChanged(findContextInbound(256));
/*  422 */     return this;
/*      */   }
/*      */   
/*      */   static void invokeChannelWritabilityChanged(AbstractChannelHandlerContext next) {
/*  426 */     EventExecutor executor = next.executor();
/*  427 */     if (executor.inEventLoop()) {
/*  428 */       next.invokeChannelWritabilityChanged();
/*      */     } else {
/*  430 */       Tasks tasks = next.invokeTasks;
/*  431 */       if (tasks == null) {
/*  432 */         next.invokeTasks = tasks = new Tasks(next);
/*      */       }
/*  434 */       executor.execute(tasks.invokeChannelWritableStateChangedTask);
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeChannelWritabilityChanged() {
/*  439 */     if (invokeHandler()) {
/*      */       try {
/*  441 */         ((ChannelInboundHandler)handler()).channelWritabilityChanged(this);
/*  442 */       } catch (Throwable t) {
/*  443 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  446 */       fireChannelWritabilityChanged();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture bind(SocketAddress localAddress) {
/*  452 */     return bind(localAddress, newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture connect(SocketAddress remoteAddress) {
/*  457 */     return connect(remoteAddress, newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture connect(SocketAddress remoteAddress, SocketAddress localAddress) {
/*  462 */     return connect(remoteAddress, localAddress, newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture disconnect() {
/*  467 */     return disconnect(newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture close() {
/*  472 */     return close(newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture deregister() {
/*  477 */     return deregister(newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture bind(final SocketAddress localAddress, final ChannelPromise promise) {
/*  482 */     ObjectUtil.checkNotNull(localAddress, "localAddress");
/*  483 */     if (isNotValidPromise(promise, false))
/*      */     {
/*  485 */       return promise;
/*      */     }
/*      */     
/*  488 */     final AbstractChannelHandlerContext next = findContextOutbound(512);
/*  489 */     EventExecutor executor = next.executor();
/*  490 */     if (executor.inEventLoop()) {
/*  491 */       next.invokeBind(localAddress, promise);
/*      */     } else {
/*  493 */       safeExecute(executor, new Runnable()
/*      */           {
/*      */             public void run() {
/*  496 */               next.invokeBind(localAddress, promise);
/*      */             }
/*      */           }promise, null, false);
/*      */     } 
/*  500 */     return promise;
/*      */   }
/*      */   
/*      */   private void invokeBind(SocketAddress localAddress, ChannelPromise promise) {
/*  504 */     if (invokeHandler()) {
/*      */       try {
/*  506 */         ((ChannelOutboundHandler)handler()).bind(this, localAddress, promise);
/*  507 */       } catch (Throwable t) {
/*  508 */         notifyOutboundHandlerException(t, promise);
/*      */       } 
/*      */     } else {
/*  511 */       bind(localAddress, promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture connect(SocketAddress remoteAddress, ChannelPromise promise) {
/*  517 */     return connect(remoteAddress, null, promise);
/*      */   }
/*      */ 
/*      */ 
/*      */   
/*      */   public ChannelFuture connect(final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise promise) {
/*  523 */     ObjectUtil.checkNotNull(remoteAddress, "remoteAddress");
/*      */     
/*  525 */     if (isNotValidPromise(promise, false))
/*      */     {
/*  527 */       return promise;
/*      */     }
/*      */     
/*  530 */     final AbstractChannelHandlerContext next = findContextOutbound(1024);
/*  531 */     EventExecutor executor = next.executor();
/*  532 */     if (executor.inEventLoop()) {
/*  533 */       next.invokeConnect(remoteAddress, localAddress, promise);
/*      */     } else {
/*  535 */       safeExecute(executor, new Runnable()
/*      */           {
/*      */             public void run() {
/*  538 */               next.invokeConnect(remoteAddress, localAddress, promise);
/*      */             }
/*      */           }promise, null, false);
/*      */     } 
/*  542 */     return promise;
/*      */   }
/*      */   
/*      */   private void invokeConnect(SocketAddress remoteAddress, SocketAddress localAddress, ChannelPromise promise) {
/*  546 */     if (invokeHandler()) {
/*      */       try {
/*  548 */         ((ChannelOutboundHandler)handler()).connect(this, remoteAddress, localAddress, promise);
/*  549 */       } catch (Throwable t) {
/*  550 */         notifyOutboundHandlerException(t, promise);
/*      */       } 
/*      */     } else {
/*  553 */       connect(remoteAddress, localAddress, promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture disconnect(final ChannelPromise promise) {
/*  559 */     if (!channel().metadata().hasDisconnect())
/*      */     {
/*      */       
/*  562 */       return close(promise);
/*      */     }
/*  564 */     if (isNotValidPromise(promise, false))
/*      */     {
/*  566 */       return promise;
/*      */     }
/*      */     
/*  569 */     final AbstractChannelHandlerContext next = findContextOutbound(2048);
/*  570 */     EventExecutor executor = next.executor();
/*  571 */     if (executor.inEventLoop()) {
/*  572 */       next.invokeDisconnect(promise);
/*      */     } else {
/*  574 */       safeExecute(executor, new Runnable()
/*      */           {
/*      */             public void run() {
/*  577 */               next.invokeDisconnect(promise);
/*      */             }
/*      */           },  promise, null, false);
/*      */     } 
/*  581 */     return promise;
/*      */   }
/*      */   
/*      */   private void invokeDisconnect(ChannelPromise promise) {
/*  585 */     if (invokeHandler()) {
/*      */       try {
/*  587 */         ((ChannelOutboundHandler)handler()).disconnect(this, promise);
/*  588 */       } catch (Throwable t) {
/*  589 */         notifyOutboundHandlerException(t, promise);
/*      */       } 
/*      */     } else {
/*  592 */       disconnect(promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture close(final ChannelPromise promise) {
/*  598 */     if (isNotValidPromise(promise, false))
/*      */     {
/*  600 */       return promise;
/*      */     }
/*      */     
/*  603 */     final AbstractChannelHandlerContext next = findContextOutbound(4096);
/*  604 */     EventExecutor executor = next.executor();
/*  605 */     if (executor.inEventLoop()) {
/*  606 */       next.invokeClose(promise);
/*      */     } else {
/*  608 */       safeExecute(executor, new Runnable()
/*      */           {
/*      */             public void run() {
/*  611 */               next.invokeClose(promise);
/*      */             }
/*      */           },  promise, null, false);
/*      */     } 
/*      */     
/*  616 */     return promise;
/*      */   }
/*      */   
/*      */   private void invokeClose(ChannelPromise promise) {
/*  620 */     if (invokeHandler()) {
/*      */       try {
/*  622 */         ((ChannelOutboundHandler)handler()).close(this, promise);
/*  623 */       } catch (Throwable t) {
/*  624 */         notifyOutboundHandlerException(t, promise);
/*      */       } 
/*      */     } else {
/*  627 */       close(promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture deregister(final ChannelPromise promise) {
/*  633 */     if (isNotValidPromise(promise, false))
/*      */     {
/*  635 */       return promise;
/*      */     }
/*      */     
/*  638 */     final AbstractChannelHandlerContext next = findContextOutbound(8192);
/*  639 */     EventExecutor executor = next.executor();
/*  640 */     if (executor.inEventLoop()) {
/*  641 */       next.invokeDeregister(promise);
/*      */     } else {
/*  643 */       safeExecute(executor, new Runnable()
/*      */           {
/*      */             public void run() {
/*  646 */               next.invokeDeregister(promise);
/*      */             }
/*      */           },  promise, null, false);
/*      */     } 
/*      */     
/*  651 */     return promise;
/*      */   }
/*      */   
/*      */   private void invokeDeregister(ChannelPromise promise) {
/*  655 */     if (invokeHandler()) {
/*      */       try {
/*  657 */         ((ChannelOutboundHandler)handler()).deregister(this, promise);
/*  658 */       } catch (Throwable t) {
/*  659 */         notifyOutboundHandlerException(t, promise);
/*      */       } 
/*      */     } else {
/*  662 */       deregister(promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext read() {
/*  668 */     AbstractChannelHandlerContext next = findContextOutbound(16384);
/*  669 */     EventExecutor executor = next.executor();
/*  670 */     if (executor.inEventLoop()) {
/*  671 */       next.invokeRead();
/*      */     } else {
/*  673 */       Tasks tasks = next.invokeTasks;
/*  674 */       if (tasks == null) {
/*  675 */         next.invokeTasks = tasks = new Tasks(next);
/*      */       }
/*  677 */       executor.execute(tasks.invokeReadTask);
/*      */     } 
/*      */     
/*  680 */     return this;
/*      */   }
/*      */   
/*      */   private void invokeRead() {
/*  684 */     if (invokeHandler()) {
/*      */       try {
/*  686 */         ((ChannelOutboundHandler)handler()).read(this);
/*  687 */       } catch (Throwable t) {
/*  688 */         invokeExceptionCaught(t);
/*      */       } 
/*      */     } else {
/*  691 */       read();
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture write(Object msg) {
/*  697 */     return write(msg, newPromise());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture write(Object msg, ChannelPromise promise) {
/*  702 */     write(msg, false, promise);
/*      */     
/*  704 */     return promise;
/*      */   }
/*      */   
/*      */   void invokeWrite(Object msg, ChannelPromise promise) {
/*  708 */     if (invokeHandler()) {
/*  709 */       invokeWrite0(msg, promise);
/*      */     } else {
/*  711 */       write(msg, promise);
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeWrite0(Object msg, ChannelPromise promise) {
/*      */     try {
/*  717 */       ((ChannelOutboundHandler)handler()).write(this, msg, promise);
/*  718 */     } catch (Throwable t) {
/*  719 */       notifyOutboundHandlerException(t, promise);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelHandlerContext flush() {
/*  725 */     AbstractChannelHandlerContext next = findContextOutbound(65536);
/*  726 */     EventExecutor executor = next.executor();
/*  727 */     if (executor.inEventLoop()) {
/*  728 */       next.invokeFlush();
/*      */     } else {
/*  730 */       Tasks tasks = next.invokeTasks;
/*  731 */       if (tasks == null) {
/*  732 */         next.invokeTasks = tasks = new Tasks(next);
/*      */       }
/*  734 */       safeExecute(executor, tasks.invokeFlushTask, channel().voidPromise(), null, false);
/*      */     } 
/*      */     
/*  737 */     return this;
/*      */   }
/*      */   
/*      */   private void invokeFlush() {
/*  741 */     if (invokeHandler()) {
/*  742 */       invokeFlush0();
/*      */     } else {
/*  744 */       flush();
/*      */     } 
/*      */   }
/*      */   
/*      */   private void invokeFlush0() {
/*      */     try {
/*  750 */       ((ChannelOutboundHandler)handler()).flush(this);
/*  751 */     } catch (Throwable t) {
/*  752 */       invokeExceptionCaught(t);
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture writeAndFlush(Object msg, ChannelPromise promise) {
/*  758 */     write(msg, true, promise);
/*  759 */     return promise;
/*      */   }
/*      */   
/*      */   void invokeWriteAndFlush(Object msg, ChannelPromise promise) {
/*  763 */     if (invokeHandler()) {
/*  764 */       invokeWrite0(msg, promise);
/*  765 */       invokeFlush0();
/*      */     } else {
/*  767 */       writeAndFlush(msg, promise);
/*      */     } 
/*      */   }
/*      */   
/*      */   private void write(Object msg, boolean flush, ChannelPromise promise) {
/*  772 */     ObjectUtil.checkNotNull(msg, "msg");
/*      */     try {
/*  774 */       if (isNotValidPromise(promise, true)) {
/*  775 */         ReferenceCountUtil.release(msg);
/*      */         
/*      */         return;
/*      */       } 
/*  779 */     } catch (RuntimeException e) {
/*  780 */       ReferenceCountUtil.release(msg);
/*  781 */       throw e;
/*      */     } 
/*      */     
/*  784 */     AbstractChannelHandlerContext next = findContextOutbound(flush ? 98304 : 32768);
/*      */     
/*  786 */     Object m = this.pipeline.touch(msg, next);
/*  787 */     EventExecutor executor = next.executor();
/*  788 */     if (executor.inEventLoop()) {
/*  789 */       if (flush) {
/*  790 */         next.invokeWriteAndFlush(m, promise);
/*      */       } else {
/*  792 */         next.invokeWrite(m, promise);
/*      */       } 
/*      */     } else {
/*  795 */       WriteTask task = WriteTask.newInstance(next, m, promise, flush);
/*  796 */       if (!safeExecute(executor, task, promise, m, !flush))
/*      */       {
/*      */ 
/*      */ 
/*      */         
/*  801 */         task.cancel();
/*      */       }
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture writeAndFlush(Object msg) {
/*  808 */     return writeAndFlush(msg, newPromise());
/*      */   }
/*      */ 
/*      */ 
/*      */   
/*      */   private static void notifyOutboundHandlerException(Throwable cause, ChannelPromise promise) {
/*  814 */     PromiseNotificationUtil.tryFailure(promise, cause, (promise instanceof VoidChannelPromise) ? null : logger);
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelPromise newPromise() {
/*  819 */     return new DefaultChannelPromise(channel(), executor());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelProgressivePromise newProgressivePromise() {
/*  824 */     return new DefaultChannelProgressivePromise(channel(), executor());
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture newSucceededFuture() {
/*  829 */     ChannelFuture succeededFuture = this.succeededFuture;
/*  830 */     if (succeededFuture == null) {
/*  831 */       this.succeededFuture = succeededFuture = new SucceededChannelFuture(channel(), executor());
/*      */     }
/*  833 */     return succeededFuture;
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelFuture newFailedFuture(Throwable cause) {
/*  838 */     return new FailedChannelFuture(channel(), executor(), cause);
/*      */   }
/*      */   
/*      */   private boolean isNotValidPromise(ChannelPromise promise, boolean allowVoidPromise) {
/*  842 */     ObjectUtil.checkNotNull(promise, "promise");
/*      */     
/*  844 */     if (promise.isDone()) {
/*      */ 
/*      */ 
/*      */ 
/*      */       
/*  849 */       if (promise.isCancelled()) {
/*  850 */         return true;
/*      */       }
/*  852 */       throw new IllegalArgumentException("promise already done: " + promise);
/*      */     } 
/*      */     
/*  855 */     if (promise.channel() != channel()) {
/*  856 */       throw new IllegalArgumentException(String.format("promise.channel does not match: %s (expected: %s)", new Object[] { promise
/*  857 */               .channel(), channel() }));
/*      */     }
/*      */     
/*  860 */     if (promise.getClass() == DefaultChannelPromise.class) {
/*  861 */       return false;
/*      */     }
/*      */     
/*  864 */     if (!allowVoidPromise && promise instanceof VoidChannelPromise) {
/*  865 */       throw new IllegalArgumentException(
/*  866 */           StringUtil.simpleClassName(VoidChannelPromise.class) + " not allowed for this operation");
/*      */     }
/*      */     
/*  869 */     if (promise instanceof AbstractChannel.CloseFuture) {
/*  870 */       throw new IllegalArgumentException(
/*  871 */           StringUtil.simpleClassName(AbstractChannel.CloseFuture.class) + " not allowed in a pipeline");
/*      */     }
/*  873 */     return false;
/*      */   }
/*      */   
/*      */   private AbstractChannelHandlerContext findContextInbound(int mask) {
/*  877 */     AbstractChannelHandlerContext ctx = this;
/*  878 */     EventExecutor currentExecutor = executor();
/*      */     while (true) {
/*  880 */       ctx = ctx.next;
/*  881 */       if (!skipContext(ctx, currentExecutor, mask, 510))
/*  882 */         return ctx; 
/*      */     } 
/*      */   }
/*      */   private AbstractChannelHandlerContext findContextOutbound(int mask) {
/*  886 */     AbstractChannelHandlerContext ctx = this;
/*  887 */     EventExecutor currentExecutor = executor();
/*      */     while (true) {
/*  889 */       ctx = ctx.prev;
/*  890 */       if (!skipContext(ctx, currentExecutor, mask, 130560)) {
/*  891 */         return ctx;
/*      */       }
/*      */     } 
/*      */   }
/*      */   
/*      */   private static boolean skipContext(AbstractChannelHandlerContext ctx, EventExecutor currentExecutor, int mask, int onlyMask) {
/*  897 */     return ((ctx.executionMask & (onlyMask | mask)) == 0 || (ctx
/*      */ 
/*      */ 
/*      */ 
/*      */       
/*  902 */       .executor() == currentExecutor && (ctx.executionMask & mask) == 0));
/*      */   }
/*      */ 
/*      */   
/*      */   public ChannelPromise voidPromise() {
/*  907 */     return channel().voidPromise();
/*      */   }
/*      */   
/*      */   final void setRemoved() {
/*  911 */     this.handlerState = 3;
/*      */   }
/*      */   
/*      */   final boolean setAddComplete() {
/*      */     while (true) {
/*  916 */       int oldState = this.handlerState;
/*  917 */       if (oldState == 3) {
/*  918 */         return false;
/*      */       }
/*      */ 
/*      */ 
/*      */       
/*  923 */       if (HANDLER_STATE_UPDATER.compareAndSet(this, oldState, 2)) {
/*  924 */         return true;
/*      */       }
/*      */     } 
/*      */   }
/*      */   
/*      */   final void setAddPending() {
/*  930 */     boolean updated = HANDLER_STATE_UPDATER.compareAndSet(this, 0, 1);
/*  931 */     assert updated;
/*      */   }
/*      */ 
/*      */ 
/*      */   
/*      */   final void callHandlerAdded() throws Exception {
/*  937 */     if (setAddComplete()) {
/*  938 */       handler().handlerAdded(this);
/*      */     }
/*      */   }
/*      */ 
/*      */   
/*      */   final void callHandlerRemoved() throws Exception {
/*      */     try {
/*  945 */       if (this.handlerState == 2) {
/*  946 */         handler().handlerRemoved(this);
/*      */       }
/*      */     } finally {
/*      */       
/*  950 */       setRemoved();
/*      */     } 
/*      */   }
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */ 
/*      */   
/*      */   private boolean invokeHandler() {
/*  964 */     int handlerState = this.handlerState;
/*  965 */     return (handlerState == 2 || (!this.ordered && handlerState == 1));
/*      */   }
/*      */ 
/*      */   
/*      */   public boolean isRemoved() {
/*  970 */     return (this.handlerState == 3);
/*      */   }
/*      */ 
/*      */   
/*      */   public <T> Attribute<T> attr(AttributeKey<T> key) {
/*  975 */     return channel().attr(key);
/*      */   }
/*      */ 
/*      */   
/*      */   public <T> boolean hasAttr(AttributeKey<T> key) {
/*  980 */     return channel().hasAttr(key);
/*      */   }
/*      */ 
/*      */   
/*      */   private static boolean safeExecute(EventExecutor executor, Runnable runnable, ChannelPromise promise, Object msg, boolean lazy) {
/*      */     try {
/*  986 */       if (lazy && executor instanceof AbstractEventExecutor) {
/*  987 */         ((AbstractEventExecutor)executor).lazyExecute(runnable);
/*      */       } else {
/*  989 */         executor.execute(runnable);
/*      */       } 
/*  991 */       return true;
/*  992 */     } catch (Throwable cause) {
/*      */       try {
/*  994 */         if (msg != null) {
/*  995 */           ReferenceCountUtil.release(msg);
/*      */         }
/*      */       } finally {
/*  998 */         promise.setFailure(cause);
/*      */       } 
/* 1000 */       return false;
/*      */     } 
/*      */   }
/*      */ 
/*      */   
/*      */   public String toHintString() {
/* 1006 */     return '\'' + this.name + "' will handle the message from this point.";
/*      */   }
/*      */ 
/*      */   
/*      */   public String toString() {
/* 1011 */     return StringUtil.simpleClassName(ChannelHandlerContext.class) + '(' + this.name + ", " + channel() + ')';
/*      */   }
/*      */   
/*      */   static final class WriteTask implements Runnable {
/* 1015 */     private static final ObjectPool<WriteTask> RECYCLER = ObjectPool.newPool(new ObjectPool.ObjectCreator<WriteTask>()
/*      */         {
/*      */           public AbstractChannelHandlerContext.WriteTask newObject(ObjectPool.Handle<AbstractChannelHandlerContext.WriteTask> handle) {
/* 1018 */             return new AbstractChannelHandlerContext.WriteTask(handle);
/*      */           }
/*      */         });
/*      */ 
/*      */     
/*      */     static WriteTask newInstance(AbstractChannelHandlerContext ctx, Object msg, ChannelPromise promise, boolean flush) {
/* 1024 */       WriteTask task = (WriteTask)RECYCLER.get();
/* 1025 */       init(task, ctx, msg, promise, flush);
/* 1026 */       return task;
/*      */     }
/*      */ 
/*      */     
/* 1030 */     private static final boolean ESTIMATE_TASK_SIZE_ON_SUBMIT = SystemPropertyUtil.getBoolean("rapygames.libs.io.netty.transport.estimateSizeOnSubmit", true);
/*      */ 
/*      */ 
/*      */     
/* 1034 */     private static final int WRITE_TASK_OVERHEAD = SystemPropertyUtil.getInt("rapygames.libs.io.netty.transport.writeTaskSizeOverhead", 32);
/*      */     
/*      */     private final ObjectPool.Handle<WriteTask> handle;
/*      */     
/*      */     private AbstractChannelHandlerContext ctx;
/*      */     private Object msg;
/*      */     private ChannelPromise promise;
/*      */     private int size;
/*      */     
/*      */     private WriteTask(ObjectPool.Handle<? extends WriteTask> handle) {
/* 1044 */       this.handle = (ObjectPool.Handle)handle;
/*      */     }
/*      */ 
/*      */     
/*      */     protected static void init(WriteTask task, AbstractChannelHandlerContext ctx, Object msg, ChannelPromise promise, boolean flush) {
/* 1049 */       task.ctx = ctx;
/* 1050 */       task.msg = msg;
/* 1051 */       task.promise = promise;
/*      */       
/* 1053 */       if (ESTIMATE_TASK_SIZE_ON_SUBMIT) {
/* 1054 */         task.size = ctx.pipeline.estimatorHandle().size(msg) + WRITE_TASK_OVERHEAD;
/* 1055 */         ctx.pipeline.incrementPendingOutboundBytes(task.size);
/*      */       } else {
/* 1057 */         task.size = 0;
/*      */       } 
/* 1059 */       if (flush) {
/* 1060 */         task.size |= Integer.MIN_VALUE;
/*      */       }
/*      */     }
/*      */ 
/*      */     
/*      */     public void run() {
/*      */       try {
/* 1067 */         decrementPendingOutboundBytes();
/* 1068 */         if (this.size >= 0) {
/* 1069 */           this.ctx.invokeWrite(this.msg, this.promise);
/*      */         } else {
/* 1071 */           this.ctx.invokeWriteAndFlush(this.msg, this.promise);
/*      */         } 
/*      */       } finally {
/* 1074 */         recycle();
/*      */       } 
/*      */     }
/*      */     
/*      */     void cancel() {
/*      */       try {
/* 1080 */         decrementPendingOutboundBytes();
/*      */       } finally {
/* 1082 */         recycle();
/*      */       } 
/*      */     }
/*      */     
/*      */     private void decrementPendingOutboundBytes() {
/* 1087 */       if (ESTIMATE_TASK_SIZE_ON_SUBMIT) {
/* 1088 */         this.ctx.pipeline.decrementPendingOutboundBytes((this.size & Integer.MAX_VALUE));
/*      */       }
/*      */     }
/*      */ 
/*      */     
/*      */     private void recycle() {
/* 1094 */       this.ctx = null;
/* 1095 */       this.msg = null;
/* 1096 */       this.promise = null;
/* 1097 */       this.handle.recycle(this);
/*      */     } }
/*      */   
/*      */   private static final class Tasks {
/*      */     private final AbstractChannelHandlerContext next;
/*      */     
/* 1103 */     private final Runnable invokeChannelReadCompleteTask = new Runnable()
/*      */       {
/*      */         public void run() {
/* 1106 */           AbstractChannelHandlerContext.Tasks.this.next.invokeChannelReadComplete();
/*      */         }
/*      */       };
/* 1109 */     private final Runnable invokeReadTask = new Runnable()
/*      */       {
/*      */         public void run() {
/* 1112 */           AbstractChannelHandlerContext.Tasks.this.next.invokeRead();
/*      */         }
/*      */       };
/* 1115 */     private final Runnable invokeChannelWritableStateChangedTask = new Runnable()
/*      */       {
/*      */         public void run() {
/* 1118 */           AbstractChannelHandlerContext.Tasks.this.next.invokeChannelWritabilityChanged();
/*      */         }
/*      */       };
/* 1121 */     private final Runnable invokeFlushTask = new Runnable()
/*      */       {
/*      */         public void run() {
/* 1124 */           AbstractChannelHandlerContext.Tasks.this.next.invokeFlush();
/*      */         }
/*      */       };
/*      */     
/*      */     Tasks(AbstractChannelHandlerContext next) {
/* 1129 */       this.next = next;
/*      */     }
/*      */   }
/*      */ }


/* Location:              C:\Users\bosiwo\Downloads\RAPY-PlatformCore.jar!\rapygames\libs\io\netty\channel\AbstractChannelHandlerContext.class
 * Java compiler version: 6 (50.0)
 * JD-Core Version:       1.1.3
 */