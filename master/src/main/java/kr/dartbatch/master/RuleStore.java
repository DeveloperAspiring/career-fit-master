package kr.dartbatch.master;

import java.util.List;
import java.util.function.Supplier;

interface RuleStore {
    record Proposal(long id, long attempt, String hash, String evidence, String status, String reviewer) {}
    record Release(long id, String hash, List<Long> items) {}

    <T> T atomic(Supplier<T> action);
    boolean submitted(long attempt, String evidence);
    boolean verified(long attempt, String evidence);
    Proposal find(long attempt, String hash);
    long insert(long attempt, String hash, String evidence);
    Proposal proposal(long id, boolean lock);
    void decide(Proposal p, String status, String reviewer);
    Release active();
    long replace(long expected, String hash, String proof, List<Long> items);
}
