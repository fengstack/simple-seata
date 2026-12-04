package io.spring2go.seata.server.session;

import io.spring2go.seata.core.model.GlobalStatus;

import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory global session manager.
 */
public class SessionManager {
    private static final long FINISHED_STATUS_TTL_MS = 5 * 60 * 1000L;
    private static final int MAX_FINISHED_STATUS_SIZE = 10000;

    private static final class FinishedStatus {
        final GlobalStatus status;
        final long finishTime;

        FinishedStatus(GlobalStatus status, long finishTime) {
            this.status = status;
            this.finishTime = finishTime;
        }
    }

    private final ConcurrentMap<Long, GlobalSession> sessionMap = new ConcurrentHashMap<>();
    private final ConcurrentMap<Long, FinishedStatus> finishedStatusMap = new ConcurrentHashMap<>();

    public void addGlobalSession(GlobalSession session) {
        sessionMap.put(session.getTransactionId(), session);
    }

    public GlobalSession findGlobalSession(Long transactionId) {
        if (transactionId == null) {
            return null;
        }
        return sessionMap.get(transactionId);
    }

    public void removeGlobalSession(GlobalSession session) {
        if (session != null) {
            sessionMap.remove(session.getTransactionId());
        }
    }

    public void removeGlobalSession(Long transactionId) {
        if (transactionId != null) {
            sessionMap.remove(transactionId);
        }
    }

    public Collection<GlobalSession> allSessions() {
        return sessionMap.values();
    }

    /**
     * 记录已结束全局事务的终态（带 TTL 与容量上限），防止会话移除后
     * 迟到的提交/回滚请求将"已回滚/已超时回滚"误判为幂等成功。
     */
    public void recordFinishedStatus(long transactionId, GlobalStatus status) {
        if (status == null) {
            return;
        }
        long now = System.currentTimeMillis();
        if (finishedStatusMap.size() >= MAX_FINISHED_STATUS_SIZE) {
            evictExpiredAndExcess(now);
        }
        finishedStatusMap.put(transactionId, new FinishedStatus(status, now));
    }

    public GlobalStatus findFinishedStatus(Long transactionId) {
        if (transactionId == null) {
            return null;
        }
        FinishedStatus fs = finishedStatusMap.get(transactionId);
        if (fs == null) {
            return null;
        }
        if (System.currentTimeMillis() - fs.finishTime > FINISHED_STATUS_TTL_MS) {
            finishedStatusMap.remove(transactionId, fs);
            return null;
        }
        return fs.status;
    }

    private void evictExpiredAndExcess(long now) {
        Iterator<Map.Entry<Long, FinishedStatus>> iterator = finishedStatusMap.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<Long, FinishedStatus> entry = iterator.next();
            if (now - entry.getValue().finishTime > FINISHED_STATUS_TTL_MS) {
                iterator.remove();
            }
        }
        while (finishedStatusMap.size() >= MAX_FINISHED_STATUS_SIZE) {
            Long oldestKey = null;
            long oldestTime = Long.MAX_VALUE;
            for (Map.Entry<Long, FinishedStatus> entry : finishedStatusMap.entrySet()) {
                if (entry.getValue().finishTime < oldestTime) {
                    oldestTime = entry.getValue().finishTime;
                    oldestKey = entry.getKey();
                }
            }
            if (oldestKey == null) {
                break;
            }
            finishedStatusMap.remove(oldestKey);
        }
    }
}
