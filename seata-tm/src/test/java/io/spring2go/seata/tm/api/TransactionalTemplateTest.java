package io.spring2go.seata.tm.api;

import io.spring2go.seata.core.context.RootContext;
import io.spring2go.seata.core.exception.TransactionException;
import io.spring2go.seata.core.exception.TransactionExceptionCode;
import io.spring2go.seata.core.model.GlobalStatus;
import io.spring2go.seata.core.model.TransactionManager;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class TransactionalTemplateTest {

    static class DummyTransactionManager implements TransactionManager {
        int beginCount = 0;
        int commitCount = 0;
        int rollbackCount = 0;
        boolean beginCalled = false;
        boolean commitCalled = false;
        boolean rollbackCalled = false;
        GlobalStatus commitStatusToReturn = GlobalStatus.Committed;
        String lastAppId;
        String lastTxServiceGroup;
        String xid = "127.0.0.1:8091:2001";

        @Override
        public String begin(String applicationId, String transactionServiceGroup, String name, int timeout) throws TransactionException {
            beginCalled = true;
            beginCount++;
            lastAppId = applicationId;
            lastTxServiceGroup = transactionServiceGroup;
            return xid;
        }

        @Override
        public GlobalStatus commit(String xid) throws TransactionException {
            commitCalled = true;
            commitCount++;
            return commitStatusToReturn;
        }

        @Override
        public GlobalStatus rollback(String xid) throws TransactionException {
            rollbackCalled = true;
            rollbackCount++;
            return GlobalStatus.Rollbacked;
        }

        @Override
        public GlobalStatus getStatus(String xid) throws TransactionException {
            return GlobalStatus.Begin;
        }
    }

    @Before
    @After
    public void cleanup() {
        RootContext.unbind();
    }

    @Test
    public void testSuccessfulExecution() throws Throwable {
        DummyTransactionManager tm = new DummyTransactionManager();
        TransactionalTemplate template = new TransactionalTemplate(tm);

        String result = template.execute(() -> {
            Assert.assertTrue(RootContext.inGlobalTransaction());
            Assert.assertEquals(tm.xid, RootContext.getXID());
            return "SUCCESS";
        });

        Assert.assertEquals("SUCCESS", result);
        Assert.assertTrue(tm.beginCalled);
        Assert.assertTrue(tm.commitCalled);
        Assert.assertFalse(tm.rollbackCalled);
        Assert.assertFalse(RootContext.inGlobalTransaction());
    }

    @Test
    public void testExceptionExecutionTriggersRollback() throws Throwable {
        DummyTransactionManager tm = new DummyTransactionManager();
        TransactionalTemplate template = new TransactionalTemplate(tm);

        try {
            template.execute(() -> {
                Assert.assertTrue(RootContext.inGlobalTransaction());
                throw new IllegalStateException("Business Failure");
            });
            Assert.fail("Expected exception to be re-thrown");
        } catch (IllegalStateException e) {
            Assert.assertEquals("Business Failure", e.getMessage());
        }

        Assert.assertTrue(tm.beginCalled);
        Assert.assertFalse(tm.commitCalled);
        Assert.assertTrue(tm.rollbackCalled);
        Assert.assertFalse(RootContext.inGlobalTransaction());
    }

    @Test
    public void testBeginPassesConfiguredAppIdAndTxGroup() throws Throwable {
        io.spring2go.seata.core.rpc.netty.TmRpcClient.getInstance("order-service", "order_tx_group");
        DummyTransactionManager tm = new DummyTransactionManager();
        DefaultGlobalTransaction tx = new DefaultGlobalTransaction(tm);
        tx.begin(30000, "createOrder");
        try {
            Assert.assertEquals("order-service", tm.lastAppId);
            Assert.assertEquals("order_tx_group", tm.lastTxServiceGroup);
        } finally {
            tx.commit();
        }
    }

    @Test
    public void testNestedTransactionalTemplateReusesOuterXidAndPreservesContext() throws Throwable {
        final DummyTransactionManager tm = new DummyTransactionManager();
        final TransactionalTemplate outer = new TransactionalTemplate(tm);
        final TransactionalTemplate inner = new TransactionalTemplate(tm);

        String result = outer.execute(() -> {
            Assert.assertEquals(tm.xid, RootContext.getXID());
            String innerResult = inner.execute(() -> {
                Assert.assertEquals(tm.xid, RootContext.getXID());
                return "INNER";
            });
            // 内层结束后必须仍然保持外层 XID
            Assert.assertTrue(RootContext.inGlobalTransaction());
            Assert.assertEquals(tm.xid, RootContext.getXID());
            return innerResult + "+OUTER";
        });

        Assert.assertEquals("INNER+OUTER", result);
        Assert.assertEquals(1, tm.beginCount);
        Assert.assertEquals(1, tm.commitCount);
        Assert.assertEquals(0, tm.rollbackCount);
        Assert.assertFalse(RootContext.inGlobalTransaction());
    }

    @Test
    public void testNestedExceptionRollsBackOnlyOnceByLauncher() throws Throwable {
        final DummyTransactionManager tm = new DummyTransactionManager();
        final TransactionalTemplate outer = new TransactionalTemplate(tm);
        final TransactionalTemplate inner = new TransactionalTemplate(tm);

        try {
            outer.execute(() -> {
                try {
                    inner.execute(() -> {
                        Assert.assertEquals(tm.xid, RootContext.getXID());
                        throw new IllegalStateException("inner boom");
                    });
                } catch (IllegalStateException ex) {
                    // 内层 Participant 抛异常后，不得触发 TC rollback，也不得清空外层 XID
                    Assert.assertEquals(0, tm.rollbackCount);
                    Assert.assertEquals(tm.xid, RootContext.getXID());
                    throw ex;
                }
                return null;
            });
            Assert.fail("Expected exception");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("inner boom", expected.getMessage());
        }

        Assert.assertEquals(1, tm.beginCount);
        Assert.assertEquals(0, tm.commitCount);
        Assert.assertEquals(1, tm.rollbackCount);
        Assert.assertFalse(RootContext.inGlobalTransaction());
    }

    @Test
    public void testCommitThrowsWhenTcReturnsNonCommitStatus() throws Exception {
        for (GlobalStatus unexpectedStatus : new GlobalStatus[]{GlobalStatus.TimeoutRollbacked, GlobalStatus.Rollbacking}) {
            DummyTransactionManager tm = new DummyTransactionManager();
            tm.commitStatusToReturn = unexpectedStatus;
            DefaultGlobalTransaction tx = new DefaultGlobalTransaction(tm);
            tx.begin(30000, "checkStatus");
            try {
                tx.commit();
                Assert.fail("Expected TransactionException for status " + unexpectedStatus);
            } catch (TransactionException expected) {
                Assert.assertEquals(TransactionExceptionCode.GlobalTransactionStatusInvalid, expected.getCode());
                Assert.assertFalse("RootContext must be unbound even when commit status check fails",
                        RootContext.inGlobalTransaction());
            }
        }
    }
}
