package io.spring2go.seata.tm.api;

import io.spring2go.seata.core.context.RootContext;
import io.spring2go.seata.core.exception.TransactionException;
import io.spring2go.seata.core.exception.TransactionExceptionCode;
import io.spring2go.seata.core.model.GlobalStatus;
import io.spring2go.seata.core.model.TransactionManager;
import io.spring2go.seata.core.rpc.netty.TmRpcClient;
import io.spring2go.seata.tm.DefaultTransactionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultGlobalTransaction implements GlobalTransaction {
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultGlobalTransaction.class);
    private static final int DEFAULT_GLOBAL_TX_TIMEOUT = 60000;
    private static final String DEFAULT_GLOBAL_TX_NAME = "default";

    private final TransactionManager transactionManager;
    private String xid;
    private GlobalStatus status = GlobalStatus.UnKnown;
    private GlobalTransactionRole role = GlobalTransactionRole.Launcher;

    public DefaultGlobalTransaction() {
        this(new DefaultTransactionManager());
    }

    public DefaultGlobalTransaction(TransactionManager transactionManager) {
        this.transactionManager = transactionManager;
    }

    @Override
    public void begin() throws TransactionException {
        begin(DEFAULT_GLOBAL_TX_TIMEOUT);
    }

    @Override
    public void begin(int timeout) throws TransactionException {
        begin(timeout, DEFAULT_GLOBAL_TX_NAME);
    }

    @Override
    public void begin(int timeout, String name) throws TransactionException {
        if (xid != null) {
            throw new IllegalStateException("Global transaction already began: " + xid);
        }
        if (RootContext.inGlobalTransaction()) {
            this.xid = RootContext.getXID();
            this.role = GlobalTransactionRole.Participant;
            this.status = GlobalStatus.Begin;
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Joined existing global transaction as Participant: " + this.xid);
            }
            return;
        }
        TmRpcClient tmRpcClient = TmRpcClient.getInstance();
        String appId = tmRpcClient.getApplicationId() != null ? tmRpcClient.getApplicationId() : "default";
        String txGroup = tmRpcClient.getTransactionServiceGroup() != null
                ? tmRpcClient.getTransactionServiceGroup() : "default_tx_group";
        xid = transactionManager.begin(appId, txGroup, name, timeout);
        role = GlobalTransactionRole.Launcher;
        status = GlobalStatus.Begin;
        RootContext.bind(xid);
    }

    @Override
    public void commit() throws TransactionException {
        if (role == GlobalTransactionRole.Participant) {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Ignore commit on Participant global transaction [" + xid + "]");
            }
            return;
        }
        if (xid == null) {
            return;
        }
        String currentXid = this.xid;
        try {
            status = transactionManager.commit(currentXid);
            if (status != GlobalStatus.Committed
                    && status != GlobalStatus.Committing
                    && status != GlobalStatus.CommitRetrying) {
                throw new TransactionException(TransactionExceptionCode.GlobalTransactionStatusInvalid,
                        "Failed to commit global transaction [" + currentXid + "], unexpected status: " + status);
            }
        } finally {
            RootContext.unbind();
            xid = null;
        }
    }

    @Override
    public void rollback() throws TransactionException {
        if (role == GlobalTransactionRole.Participant) {
            if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Ignore rollback on Participant global transaction [" + xid + "]");
            }
            return;
        }
        if (xid == null) {
            return;
        }
        try {
            status = transactionManager.rollback(xid);
        } finally {
            RootContext.unbind();
            xid = null;
        }
    }

    public GlobalTransactionRole getRole() {
        return role;
    }

    @Override
    public GlobalStatus getStatus() throws TransactionException {
        if (xid == null) {
            return status;
        }
        return transactionManager.getStatus(xid);
    }

    @Override
    public String getXid() {
        return xid;
    }
}
