package com.bancoxyz.batch.listener;

import java.time.Duration;
import java.time.LocalDateTime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.batch.core.listener.StepExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.stereotype.Component;

@Component
public class RendimientoBatchListener
                implements StepExecutionListener, JobExecutionListener {

        private static final Logger log = LoggerFactory.getLogger(RendimientoBatchListener.class);

        @Override
        public void beforeJob(JobExecution jobExecution) {

                log.info(
                                "============================================================");
                log.info(
                                "MONITOREO JOB -> nombre={}, parametros={}",
                                jobExecution.getJobInstance().getJobName(),
                                jobExecution.getJobParameters());
                log.info(
                                "============================================================");
        }

        @Override
        public void afterJob(JobExecution jobExecution) {

                long duracionMs = calcularDuracion(
                                jobExecution.getStartTime(),
                                jobExecution.getEndTime());

                long leidos = jobExecution.getStepExecutions()
                                .stream()
                                .mapToLong(step -> step.getReadCount())
                                .sum();

                long escritos = jobExecution.getStepExecutions()
                                .stream()
                                .mapToLong(step -> step.getWriteCount())
                                .sum();

                long omitidos = jobExecution.getStepExecutions()
                                .stream()
                                .mapToLong(step -> step.getSkipCount())
                                .sum();

                long commits = jobExecution.getStepExecutions()
                                .stream()
                                .mapToLong(step -> step.getCommitCount())
                                .sum();

                long rollbacks = jobExecution.getStepExecutions()
                                .stream()
                                .mapToLong(step -> step.getRollbackCount())
                                .sum();

                log.info(
                                "============================================================");
                log.info(
                                "RENDIMIENTO JOB -> nombre={}, estado={}, duracion={} ms",
                                jobExecution.getJobInstance().getJobName(),
                                jobExecution.getStatus(),
                                duracionMs);
                log.info(
                                "TOTALES JOB -> leidos={}, escritos={}, omitidos={}, commits={}, rollbacks={}",
                                leidos,
                                escritos,
                                omitidos,
                                commits,
                                rollbacks);
                log.info(
                                "PARAMETROS JOB -> {}",
                                jobExecution.getJobParameters());
                log.info(
                                "============================================================");
        }

        @Override
        public void beforeStep(StepExecution stepExecution) {

                log.info(
                                "MONITOREO STEP -> inicio={}, step={}",
                                stepExecution.getStartTime(),
                                stepExecution.getStepName());
        }

        @Override
        public ExitStatus afterStep(
                        StepExecution stepExecution) {

                long duracionMs = calcularDuracion(
                                stepExecution.getStartTime(),
                                stepExecution.getEndTime());

                log.info(
                                "RENDIMIENTO STEP -> step={}, estado={}, duracion={} ms, "
                                                + "leidos={}, escritos={}, omitidos={}, "
                                                + "skipRead={}, skipProcess={}, skipWrite={}, "
                                                + "commits={}, rollbacks={}",
                                stepExecution.getStepName(),
                                stepExecution.getStatus(),
                                duracionMs,
                                stepExecution.getReadCount(),
                                stepExecution.getWriteCount(),
                                stepExecution.getSkipCount(),
                                stepExecution.getReadSkipCount(),
                                stepExecution.getProcessSkipCount(),
                                stepExecution.getWriteSkipCount(),
                                stepExecution.getCommitCount(),
                                stepExecution.getRollbackCount());

                return null;
        }

        private long calcularDuracion(
                        LocalDateTime inicio,
                        LocalDateTime fin) {

                if (inicio == null || fin == null) {
                        return 0L;
                }

                return Duration.between(inicio, fin).toMillis();
        }
}
