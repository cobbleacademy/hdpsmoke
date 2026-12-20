package com.hsm.core.scheduler;

import com.hsm.core.config.HsmProperties;
import com.hsm.core.lock.JobAlreadyRunningException;
import com.hsm.core.service.DekRetirementService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Component;

/**
 * Runs DekRetirementService on DEK_RETIREMENT_CRON (5-field, default daily 03:30,
 * after named-DEK rotation at 03:00). Every pod schedules it; the KEK-wrap job lock
 * lets one pod per database sweep and the rest log a skip. Not in demo mode.
 */
@Component
public class DekRetirementScheduler {

    private static final Logger log = LoggerFactory.getLogger(DekRetirementScheduler.class);

    private final DekRetirementService retirementService;
    private final HsmProperties properties;
    private final TaskScheduler taskScheduler;

    public DekRetirementScheduler(DekRetirementService retirementService, HsmProperties properties, TaskScheduler taskScheduler) {
        this.retirementService = retirementService;
        this.properties = properties;
        this.taskScheduler = taskScheduler;
    }

    @PostConstruct
    public void start() {
        HsmProperties.DekRetirement config = properties.dekRetirement();
        if (properties.demoMode() || config == null || !config.enabled()) {
            return;
        }
        taskScheduler.schedule(this::runJob, new CronTrigger(toSpringCron(config.cron())));
        log.info("dek_retirement_scheduler_started cron={}", config.cron());
    }

    private void runJob() {
        log.info("dek_retirement_job_triggered");
        try {
            retirementService.sweep("scheduler");
        } catch (JobAlreadyRunningException e) {
            log.info("dek_retirement_job_skipped reason=already_running");
        } catch (Exception e) {
            log.error("dek_retirement_job_failed error={}", e.getMessage(), e);
        }
    }

    static String toSpringCron(String cronExpr) {
        String[] fields = cronExpr.trim().split("\\s+");
        if (fields.length != 5) {
            throw new IllegalArgumentException(
                    "DEK_RETIREMENT_CRON must have exactly 5 fields (minute hour day month day-of-week), got: " + cronExpr);
        }
        return "0 " + cronExpr.trim();
    }
}
