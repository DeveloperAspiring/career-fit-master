package kr.dartbatch.master;

import kr.dartbatch.common.Bootstrap;
import kr.dartbatch.common.DiagnosticJob;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

@SpringBootConfiguration
@Import(DiagnosticJob.class)
public class MasterApplication {
    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("--network")) {
            NetworkMaster.run(java.nio.file.Path.of(args[1]));
            return;
        }
        System.exit(Bootstrap.run(MasterApplication.class, Bootstrap.Role.MASTER, args));
    }

    @Bean
    DiagnosticJob.Probe masterProbe() {
        return DiagnosticJob::checkMysqlDriver;
    }
}
