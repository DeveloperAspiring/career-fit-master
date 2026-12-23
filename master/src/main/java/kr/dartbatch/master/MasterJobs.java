package kr.dartbatch.master;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;

public final class MasterJobs {
    private MasterJobs() {}

    /** A bounded sweep. Each candidate commits independently of the job metadata. */
    public static Job monitor(JobRepository repository, WorkerRegistry registry, PrimaryDispatcher dispatcher,
                              int limit) {
        var step = new StepBuilder("scanPrimary", repository).tasklet((contribution, context) -> {
            registry.scan(limit);
            if (dispatcher.recoverable()) new Recovery(dispatcher,java.util.Set.of()).sweep(limit);
            else dispatcher.scan(limit);
            return RepeatStatus.FINISHED;
        }).build();
        return new JobBuilder("monitorPrimary", repository).start(step).build();
    }

    public static Job verify(JobRepository repository,Recovery recovery,int limit,
                             java.util.function.Function<Checkpoints.Target,Checkpoints.Review> verifier) {
        var step = new StepBuilder("verifyCandidates",repository).tasklet((contribution,context)->{
            recovery.verifyOpen(limit,verifier);
            return RepeatStatus.FINISHED;
        }).build();
        return new JobBuilder("verifyPrimary",repository).start(step).build();
    }
    public static Job monitorSecondary(JobRepository repository,SecondaryMaster master,int limit,String destination) {
        var step=new StepBuilder("scanSecondary",repository).tasklet((contribution,context)->{
            master.sweep(limit,destination);
            return RepeatStatus.FINISHED;
        }).build();
        return new JobBuilder("monitorSecondary",repository).start(step).build();
    }

    public static Job verifySecondary(JobRepository repository,SecondaryMaster master,int limit) {
        var step=new StepBuilder("verifySecondaryCandidates",repository).tasklet((contribution,context)->{
            master.verifyOpen(limit);
            return RepeatStatus.FINISHED;
        }).build();
        return new JobBuilder("verifySecondary",repository).start(step).build();
    }
}
