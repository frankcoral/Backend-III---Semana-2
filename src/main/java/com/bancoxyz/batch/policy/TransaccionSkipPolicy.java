package com.bancoxyz.batch.policy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.batch.infrastructure.item.file.FlatFileParseException;
import org.springframework.stereotype.Component;

import com.bancoxyz.batch.exception.TransaccionInvalidaException;

/**
 * Política personalizada para omitir errores controlados.
 *
 * Permite que el procesamiento continúe cuando existe:
 *
 * - un registro de negocio inválido;
 * - una línea CSV que no puede ser interpretada.
 *
 * Los errores críticos no son omitidos.
 */
@Component
public class TransaccionSkipPolicy implements SkipPolicy {

    private static final Logger log = LoggerFactory.getLogger(
            TransaccionSkipPolicy.class);

    /*
     * Evita continuar indefinidamente si el archivo
     * contiene demasiados registros incorrectos.
     */
    private static final long LIMITE_OMISIONES = 10;

    @Override
    public boolean shouldSkip(
            Throwable throwable,
            long skipCount) {

        boolean errorControlado = throwable instanceof TransaccionInvalidaException
                || throwable instanceof FlatFileParseException;

        /*
         * Spring Batch puede consultar inicialmente la política
         * utilizando un skipCount negativo.
         */
        boolean dentroDelLimite = skipCount < 0
                || skipCount < LIMITE_OMISIONES;

        if (errorControlado && dentroDelLimite) {

            log.warn(
                    "[{}] SKIP POLICY -> "
                            + "Registro omitido. "
                            + "Omisiones actuales: {}. Motivo: {}",
                    Thread.currentThread().getName(),
                    Math.max(skipCount, 0),
                    throwable.getMessage());

            return true;
        }

        if (errorControlado) {

            log.error(
                    "[{}] SKIP POLICY -> "
                            + "Se alcanzo el limite de {} omisiones.",
                    Thread.currentThread().getName(),
                    LIMITE_OMISIONES);
        }

        /*
         * Una excepción que no conocemos o superar
         * el límite debe detener el Step.
         */
        return false;
    }
}