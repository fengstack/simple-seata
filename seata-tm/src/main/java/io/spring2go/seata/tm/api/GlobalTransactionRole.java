package io.spring2go.seata.tm.api;

/**
 * 事务参与角色：发起者负责向 TC 发起 begin/commit/rollback 并维护 RootContext 生命周期；
 * 参与者复用当前线程已有的全局事务 XID，不重复发起或提前结束外层事务。
 */
public enum GlobalTransactionRole {
    Launcher,
    Participant
}
