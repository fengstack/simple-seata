package io.spring2go.seata.core.protocol;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class MessageFutureTest {

    @Test
    public void testTimeoutExceptionIsThrownWhenClearedByTimer() throws Exception {
        final MessageFuture future = new MessageFuture();
        future.setTimeout(5000);

        Thread timerThread = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    Thread.sleep(30);
                } catch (InterruptedException ignored) {
                }
                future.setResultMessage(new TimeoutException("RPC timeout cleared by timer"));
            }
        });
        timerThread.start();

        try {
            future.get(2000, TimeUnit.MILLISECONDS);
            Assert.fail("Expected TimeoutException");
        } catch (TimeoutException expected) {
            Assert.assertTrue(expected.getMessage().contains("timer"));
        } finally {
            timerThread.join(1000);
        }
    }

    @Test
    public void testNullResultUnwrapsToNullInsteadOfSentinel() throws Exception {
        MessageFuture future = new MessageFuture();
        future.setResultMessage(null);

        Object result = future.get(1000, TimeUnit.MILLISECONDS);
        Assert.assertNull(result);
    }

    @Test
    public void testSetResultMessageIsIdempotentFirstWins() throws Exception {
        MessageFuture future = new MessageFuture();
        future.setResultMessage("first-response");
        future.setResultMessage(new TimeoutException("late timeout"));
        future.setResultMessage("second-response");

        Object result = future.get(1000, TimeUnit.MILLISECONDS);
        Assert.assertEquals("first-response", result);
    }
}
