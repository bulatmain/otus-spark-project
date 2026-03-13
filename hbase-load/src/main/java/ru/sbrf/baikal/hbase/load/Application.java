package ru.sbrf.baikal.hbase.load;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.Banner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ApplicationContext;
import ru.sbrf.baikal.hbase.load.api.OrderedPlan;
import ru.sbrf.baikal.hbase.load.api.OrderedPlanExecutor;

@Slf4j
@SpringBootApplication
public class Application {
    public static void main(String[] args) {
        log.info("Started HBase load test");
        ApplicationContext applicationContext = new SpringApplicationBuilder(Application.class)
                .bannerMode(Banner.Mode.LOG)
                .web(WebApplicationType.NONE)
                .run(args);
        OrderedPlan plan = applicationContext.getBean(OrderedPlan.class);
        OrderedPlanExecutor executor = applicationContext.getBean(OrderedPlanExecutor.class);
        if (!executor.canExecute(plan)) {
            log.error("There is no corresponding executors for given plan, exiting");
        }
        try {
            executor.execute(plan);
        } catch (Exception e) {
            log.error("Caught an exception, stopping plan execution", e);
        }
    }
}