package kr.dartbatch.master;

import kr.dartbatch.common.Bootstrap;
import kr.dartbatch.common.DiagnosticJob;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

@SpringBootConfiguration
@Import(DiagnosticJob.class)
public class MasterApplication {
    public static void main(String[] args) {
        System.exit(Bootstrap.run(MasterApplication.class, Bootstrap.Role.MASTER, args));
    }

    @Bean
    DiagnosticJob.Probe masterProbe() {
        return DiagnosticJob::checkMysqlDriver;
    }
}
