package com.bancoxyz.batch.policy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.batch.infrastructure.item.file.FlatFileParseException;
import org.springframework.stereotype.Component;

import com.bancoxyz.batch.exception.MovimientoAnualInvalidoException;

@Component
public class MovimientoAnualSkipPolicy
        implements SkipPolicy {

    private static final Logger log = LoggerFactory.getLogger(
            MovimientoAnualSkipPolicy.class);

    private static final long LIMITE_OMISIONES = 10;

    @Override
    public boolean shouldSkip(
            Throwable throwable,
            long skipCount) {

        boolean errorControlado = throwable instanceof MovimientoAnualInvalidoException
                || throwable instanceof FlatFileParseException;

        boolean dentroDelLimite = skipCount < 0
                || skipCount < LIMITE_OMISIONES;

        if (errorControlado && dentroDelLimite) {

            log.warn(
                    "[{}] SKIP POLICY ESTADOS -> "
                            + "Registro omitido. "
                            + "Omisiones actuales: {}. Motivo: {}",
                    Thread.currentThread().getName(),
                    Math.max(skipCount, 0),
                    throwable.getMessage());

            return true;
        }

        if (errorControlado) {

            log.error(
                    "[{}] SKIP POLICY ESTADOS -> "
                            + "Se alcanzo el limite de {} omisiones.",
                    Thread.currentThread().getName(),
                    LIMITE_OMISIONES);
        }

        return false;
    }
}