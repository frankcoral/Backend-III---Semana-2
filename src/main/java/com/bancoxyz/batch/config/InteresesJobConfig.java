package com.bancoxyz.batch.config;

import java.math.BigDecimal;

import javax.sql.DataSource;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.job.parameters.RunIdIncrementer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.infrastructure.item.support.SynchronizedItemStreamReader;
import org.springframework.batch.infrastructure.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

import com.bancoxyz.batch.listener.CuentaInteresSkipListener;
import com.bancoxyz.batch.listener.RendimientoBatchListener;
import com.bancoxyz.batch.model.CuentaInteres;
import com.bancoxyz.batch.policy.CuentaInteresSkipPolicy;
import com.bancoxyz.batch.processor.CuentaInteresProcessor;

@Configuration
public class InteresesJobConfig {

        /*
         * ITEM READER
         *
         * Reader sincronizado para permitir procesamiento
         * concurrente con los tres hilos de Semana 2.
         */
        @Bean
        public SynchronizedItemStreamReader<CuentaInteres> cuentaInteresReader() {

                FlatFileItemReader<CuentaInteres> reader = new FlatFileItemReaderBuilder<CuentaInteres>()
                                .name("cuentaInteresReader")
                                .resource(
                                                new ClassPathResource(
                                                                "data/intereses.csv"))
                                .linesToSkip(1)
                                .delimited()
                                .names(
                                                "cuenta_id",
                                                "nombre",
                                                "saldo",
                                                "edad",
                                                "tipo")
                                .fieldSetMapper(fieldSet -> {

                                        CuentaInteres cuenta = new CuentaInteres();

                                        cuenta.setCuentaId(
                                                        fieldSet.readLong(
                                                                        "cuenta_id"));

                                        cuenta.setNombre(
                                                        fieldSet.readString(
                                                                        "nombre"));

                                        String saldo = fieldSet.readString(
                                                        "saldo");

                                        if (saldo != null
                                                        && !saldo.isBlank()) {

                                                cuenta.setSaldo(
                                                                new BigDecimal(
                                                                                saldo.trim()));
                                        }

                                        String edad = fieldSet.readString(
                                                        "edad");

                                        if (edad != null
                                                        && !edad.isBlank()) {

                                                cuenta.setEdad(
                                                                Integer.valueOf(
                                                                                edad.trim()));
                                        }

                                        cuenta.setTipo(
                                                        fieldSet.readString(
                                                                        "tipo"));

                                        return cuenta;
                                })
                                .build();

                return new SynchronizedItemStreamReader<>(
                                reader);
        }

        /*
         * ITEM WRITER
         *
         * Persiste en MySQL tanto cuentas válidas como
         * casos inválidos de negocio.
         */
        @Bean
        public JdbcBatchItemWriter<CuentaInteres> cuentaInteresWriter(
                        DataSource dataSource) {

                return new JdbcBatchItemWriterBuilder<CuentaInteres>()
                                .dataSource(dataSource)
                                .sql("""
                                                INSERT INTO intereses_procesados
                                                (
                                                    cuenta_id,
                                                    nombre,
                                                    saldo_inicial,
                                                    edad,
                                                    tipo,
                                                    tasa_interes,
                                                    interes_calculado,
                                                    saldo_final,
                                                    valida,
                                                    motivo_error
                                                )
                                                VALUES
                                                (
                                                    :cuentaId,
                                                    :nombre,
                                                    :saldo,
                                                    :edad,
                                                    :tipo,
                                                    :tasaInteres,
                                                    :interesCalculado,
                                                    :saldoFinal,
                                                    :valida,
                                                    :motivoError
                                                )
                                                """)
                                .beanMapped()
                                .build();
        }

        /*
         * STEP 1
         *
         * Limpia resultados anteriores.
         */
        @Bean
        public Step limpiarInteresesStep(
                        JobRepository jobRepository,
                        PlatformTransactionManager transactionManager,
                        JdbcTemplate jdbcTemplate) {

                return new StepBuilder(
                                "limpiarInteresesStep",
                                jobRepository)
                                .tasklet((contribution, chunkContext) -> {

                                        jdbcTemplate.update(
                                                        "DELETE FROM resumen_intereses");

                                        jdbcTemplate.update(
                                                        "DELETE FROM intereses_procesados");

                                        System.out.println(
                                                        "Datos anteriores de intereses eliminados.");

                                        return RepeatStatus.FINISHED;

                                }, transactionManager)
                                .build();
        }

        /*
         * STEP 2
         *
         * - chunk = 5
         * - 3 hilos
         * - Reader sincronizado
         * - fault tolerant
         * - SkipPolicy
         * - SkipListener
         * - Retry
         */
        @Bean
        public Step procesarInteresesStep(
                        JobRepository jobRepository,
                        PlatformTransactionManager transactionManager,

                        SynchronizedItemStreamReader<CuentaInteres> cuentaInteresReader,

                        CuentaInteresProcessor cuentaInteresProcessor,

                        JdbcBatchItemWriter<CuentaInteres> cuentaInteresWriter,

                        CuentaInteresSkipPolicy cuentaInteresSkipPolicy,

                        CuentaInteresSkipListener cuentaInteresSkipListener,

                        RendimientoBatchListener rendimientoBatchListener,

                        @Qualifier("batchTaskExecutor") ThreadPoolTaskExecutor batchTaskExecutor) {

                return new StepBuilder(
                                "procesarInteresesStep",
                                jobRepository)

                                /*
                                 * Tamaño de chunk solicitado.
                                 */
                                .<CuentaInteres, CuentaInteres>chunk(5)

                                .transactionManager(
                                                transactionManager)

                                /*
                                 * Reader -> Processor -> Writer
                                 */
                                .reader(
                                                cuentaInteresReader)

                                .processor(
                                                cuentaInteresProcessor)

                                .writer(
                                                cuentaInteresWriter)

                                /*
                                 * Tolerancia a fallos.
                                 */
                                .faultTolerant()

                                /*
                                 * Errores que pueden ser omitidos
                                 * sin detener el Job.
                                 */
                                .skipPolicy(
                                                cuentaInteresSkipPolicy)

                                /*
                                 * Registro de los elementos omitidos
                                 * en output/errores_intereses.csv.
                                 */
                                .skipListener(
                                                cuentaInteresSkipListener)

                                /*
                                 * Reintento ante errores transitorios
                                 * de acceso a la base de datos.
                                 */
                                .retry(
                                                TransientDataAccessException.class)

                                .retryLimit(3)

                                /*
                                 * Procesamiento paralelo con
                                 * exactamente tres hilos.
                                 */
                                .listener(rendimientoBatchListener)

                                .taskExecutor(
                                                batchTaskExecutor)

                                .build();
        }

        /*
         * STEP 3
         *
         * Generación del resumen mensual.
         */
        @Bean
        public Step resumenInteresesStep(
                        JobRepository jobRepository,
                        PlatformTransactionManager transactionManager,
                        JdbcTemplate jdbcTemplate) {

                return new StepBuilder(
                                "resumenInteresesStep",
                                jobRepository)
                                .tasklet((contribution, chunkContext) -> {

                                        Integer totalProcesadas = jdbcTemplate.queryForObject(
                                                        """
                                                                        SELECT COUNT(*)
                                                                        FROM intereses_procesados
                                                                        """,
                                                        Integer.class);

                                        Integer totalValidas = jdbcTemplate.queryForObject(
                                                        """
                                                                        SELECT COUNT(*)
                                                                        FROM intereses_procesados
                                                                        WHERE valida = TRUE
                                                                        """,
                                                        Integer.class);

                                        Integer totalInvalidas = jdbcTemplate.queryForObject(
                                                        """
                                                                        SELECT COUNT(*)
                                                                        FROM intereses_procesados
                                                                        WHERE valida = FALSE
                                                                        """,
                                                        Integer.class);

                                        BigDecimal interesTotal = jdbcTemplate.queryForObject(
                                                        """
                                                                        SELECT COALESCE(
                                                                            SUM(interes_calculado),
                                                                            0
                                                                        )
                                                                        FROM intereses_procesados
                                                                        WHERE valida = TRUE
                                                                        """,
                                                        BigDecimal.class);

                                        jdbcTemplate.update(
                                                        """
                                                                        INSERT INTO resumen_intereses
                                                                        (
                                                                            total_procesadas,
                                                                            total_validas,
                                                                            total_invalidas,
                                                                            interes_total
                                                                        )
                                                                        VALUES (?, ?, ?, ?)
                                                                        """,
                                                        totalProcesadas,
                                                        totalValidas,
                                                        totalInvalidas,
                                                        interesTotal);

                                        System.out.println();
                                        System.out.println(
                                                        "======================================");

                                        System.out.println(
                                                        " RESUMEN JOB INTERESES - SEMANA 2");

                                        System.out.println(
                                                        "======================================");

                                        System.out.println(
                                                        "Registros persistidos : "
                                                                        + totalProcesadas);

                                        System.out.println(
                                                        "Registros validos      : "
                                                                        + totalValidas);

                                        System.out.println(
                                                        "Registros invalidos    : "
                                                                        + totalInvalidas);

                                        System.out.println(
                                                        "Interes total          : "
                                                                        + interesTotal);

                                        System.out.println(
                                                        "Chunk configurado      : 5");

                                        System.out.println(
                                                        "Hilos configurados     : 3");

                                        System.out.println(
                                                        "======================================");

                                        System.out.println();

                                        return RepeatStatus.FINISHED;

                                }, transactionManager)
                                .build();
        }

        /*
         * JOB
         */
        @Bean
        public Job interesesJob(
                        JobRepository jobRepository,

                        @Qualifier("limpiarInteresesStep") Step limpiarInteresesStep,

                        @Qualifier("procesarInteresesStep") Step procesarInteresesStep,

                        @Qualifier("resumenInteresesStep") Step resumenInteresesStep,

                        RendimientoBatchListener rendimientoBatchListener) {

                return new JobBuilder(
                                "interesesJob",
                                jobRepository)
                                .incrementer(new RunIdIncrementer())
                                .listener(rendimientoBatchListener)
                                .start(
                                                limpiarInteresesStep)
                                .next(
                                                procesarInteresesStep)
                                .next(
                                                resumenInteresesStep)
                                .build();
        }
}