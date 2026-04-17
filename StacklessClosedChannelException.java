/*    */ package rapygames.libs.io.netty.channel;
/*    */ 
/*    */ import java.nio.channels.ClosedChannelException;
/*    */ import rapygames.libs.io.netty.util.internal.ThrowableUtil;
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ 
/*    */ final class StacklessClosedChannelException
/*    */   extends ClosedChannelException
/*    */ {
/*    */   private static final long serialVersionUID = -2214806025529435136L;
/*    */   
/*    */   public Throwable fillInStackTrace() {
/* 34 */     return this;
/*    */   }
/*    */ 
/*    */ 
/*    */ 
/*    */   
/*    */   static StacklessClosedChannelException newInstance(Class<?> clazz, String method) {
/* 41 */     return (StacklessClosedChannelException)ThrowableUtil.unknownStackTrace(new StacklessClosedChannelException(), clazz, method);
/*    */   }
/*    */ }


/* Location:              C:\Users\bosiwo\Downloads\RAPY-PlatformCore.jar!\rapygames\libs\io\netty\channel\StacklessClosedChannelException.class
 * Java compiler version: 6 (50.0)
 * JD-Core Version:       1.1.3
 */