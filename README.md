# Banco XYZ - Migración de Procesos Legacy con Spring Batch

## Desarrollo Backend III (PBY2203) - Semana 2

## 1. Objetivo del proyecto

Este proyecto corresponde a la continuidad de la actividad de **Semana 1** de Desarrollo Backend III. Su objetivo es modernizar tres procesos batch legacy del **Banco XYZ** utilizando **Spring Batch**, incorporando en Semana 2 mecanismos de escalamiento, paralelismo, tolerancia a fallos, reintentos, omisiones controladas, re-ejecución y monitoreo de rendimiento.

Los tres procesos implementados son:

1. **Reporte de transacciones diarias**: valida transacciones, detecta anomalías y genera un resumen.
2. **Cálculo de intereses mensuales**: calcula intereses para cuentas de ahorro y préstamos y actualiza el saldo final.
3. **Generación de estados de cuenta anuales**: procesa movimientos anuales, consolida información por cuenta y genera un archivo de auditoría.

Los archivos CSV utilizados corresponden a los datos legacy entregados para la actividad. Los registros problemáticos se mantienen sin correcciones manuales para demostrar el funcionamiento de las políticas de tolerancia a fallos.

---

## 2. Propuesta técnica

La solución utiliza una arquitectura Spring Batch orientada a chunks y procesamiento concurrente:

```text
Archivo CSV
    ↓
SynchronizedItemStreamReader
    ↓
ItemProcessor
    ↓
chunk(5)
    ↓
3 hilos paralelos
    ↓
ItemWriter
    ↓
MySQL
```

Sobre el flujo principal se aplican mecanismos adicionales:

```text
                    ┌── Retry (máximo 3 intentos)
Reader → Processor ─┼── SkipPolicy personalizada
                    ├── SkipListener
                    ├── archivo CSV de errores
                    └── logs de rendimiento
                              ↓
                            Writer
                              ↓
                            MySQL
```

La propuesta busca que un registro incorrecto no detenga innecesariamente el lote completo y que cada decisión sea trazable mediante logs, archivos de errores y resultados persistidos.

---

## 3. Tecnologías utilizadas

- Java 17 configurado en `pom.xml`.
- Spring Boot 4.1.0.
- Spring Batch 6.
- Spring Batch JDBC.
- Spring JDBC.
- Maven / Maven Wrapper.
- MySQL Server 8.
- MySQL Workbench.
- Visual Studio Code.
- SLF4J para logging.

> El proyecto compila con `release 17`. En el equipo utilizado para las evidencias, el runtime local disponible fue Java 25.0.2, manteniendo compatibilidad con el nivel Java 17 definido por Maven.

---

## 4. Parámetros de escalamiento y estabilidad

La configuración común se encuentra en:

```text
src/main/java/com/bancoxyz/batch/config/BatchConcurrencyConfig.java
```

Parámetros utilizados:

```text
Core pool size : 3
Max pool size  : 3
Queue capacity : 10
Thread prefix  : Batch-Thread-
Chunk size     : 5
```

Cada Step principal de procesamiento utiliza:

```java
chunk(5)
.taskExecutor(batchTaskExecutor)
.faultTolerant()
.retry(TransientDataAccessException.class)
.retryLimit(3)
.skipPolicy(...)
.skipListener(...)
```

Los Readers CSV están envueltos por `SynchronizedItemStreamReader` para evitar acceso concurrente inseguro durante el procesamiento multihilo.

---

## 5. Trazabilidad de los procesos

| Proceso | Job | Step principal | Reader | Processor | Writer / salida | Política | Listener |
|---|---|---|---|---|---|---|---|
| Transacciones diarias | `transaccionesJob` | `procesarTransaccionesStep` | `transaccionReader` | `TransaccionProcessor` | `transacciones_procesadas` | `TransaccionSkipPolicy` | `TransaccionSkipListener` |
| Intereses mensuales | `interesesJob` | `procesarInteresesStep` | `cuentaInteresReader` | `CuentaInteresProcessor` | `intereses_procesados` | `CuentaInteresSkipPolicy` | `CuentaInteresSkipListener` |
| Estados anuales | `estadosCuentaAnualesJob` | `procesarMovimientosAnualesStep` | `movimientoAnualReader` | `MovimientoAnualProcessor` | `movimientos_anuales` | `MovimientoAnualSkipPolicy` | `MovimientoAnualSkipListener` |

Además, cada Job posee Steps complementarios para limpieza, resumen, consolidación o exportación según el proceso.

---

## 6. Estructura del proyecto

```text
bank-batch-migration/
│
├── src/main/java/com/bancoxyz/batch/
│   ├── config/
│   │   ├── BatchConcurrencyConfig.java
│   │   ├── TransaccionesJobConfig.java
│   │   ├── InteresesJobConfig.java
│   │   └── EstadosCuentaJobConfig.java
│   │
│   ├── exception/
│   │   ├── TransaccionInvalidaException.java
│   │   ├── CuentaInteresInvalidaException.java
│   │   └── MovimientoAnualInvalidoException.java
│   │
│   ├── listener/
│   │   ├── TransaccionSkipListener.java
│   │   ├── CuentaInteresSkipListener.java
│   │   ├── MovimientoAnualSkipListener.java
│   │   └── RendimientoBatchListener.java
│   │
│   ├── model/
│   │   ├── Transaccion.java
│   │   ├── CuentaInteres.java
│   │   └── MovimientoAnual.java
│   │
│   ├── policy/
│   │   ├── TransaccionSkipPolicy.java
│   │   ├── CuentaInteresSkipPolicy.java
│   │   └── MovimientoAnualSkipPolicy.java
│   │
│   ├── processor/
│   │   ├── TransaccionProcessor.java
│   │   ├── CuentaInteresProcessor.java
│   │   └── MovimientoAnualProcessor.java
│   │
│   └── BankBatchMigrationApplication.java
│
├── src/main/resources/
│   ├── data/
│   │   ├── transacciones.csv
│   │   ├── intereses.csv
│   │   └── cuentas_anuales.csv
│   ├── application.properties
│   └── schema.sql
│
├── output/
│   ├── errores_transacciones.csv
│   ├── errores_intereses.csv
│   ├── errores_estados_anuales.csv
│   └── estados_cuenta_anuales.csv
│
├── evidencias/
│   └── 17 capturas de ejecución y resultados
│
├── pom.xml
├── mvnw
├── mvnw.cmd
└── README.md
```

---

# 7. Job 1 - Reporte de Transacciones Diarias

## Entrada

```text
src/main/resources/data/transacciones.csv
```

## Flujo

```text
transaccionesJob
│
├── limpiarTransaccionesStep
├── procesarTransaccionesStep
│   ├── Synchronized Reader
│   ├── TransaccionProcessor
│   ├── chunk(5)
│   ├── 3 hilos
│   ├── SkipPolicy
│   ├── SkipListener
│   ├── Retry
│   └── JdbcBatchItemWriter
│
└── resumenTransaccionesStep
```

## Reglas y ejemplos

Se normaliza el tipo de transacción y se validan fecha, monto y tipo.

Ejemplos de datos tratados:

| Registro | Regla | Resultado |
|---|---|---|
| `id=3`, monto `-200` | monto negativo | Se persiste como anomalía |
| `id=4`, monto vacío | dato estructural faltante | Se omite en PROCESS |
| `id=5`, fecha `2024/01/04` | formato de fecha inválido | Se omite en READ |
| `id=8`, duplicado de otra transacción | duplicidad | Se persiste como anomalía |
| `id=10`, tipo `invalid` | tipo no permitido | Se omite en PROCESS |

La detección de duplicados utiliza `ConcurrentHashMap.newKeySet()` y `TransaccionProcessor` está declarado con `@StepScope` para que el estado del detector se reinicie en cada ejecución del Step.

## Salidas

```text
MySQL: transacciones_procesadas
MySQL: resumen_transacciones
CSV  : output/errores_transacciones.csv
```

## Resultado real obtenido

```text
Registros persistidos : 7
Registros válidos      : 5
Anomalías persistidas  : 2
Total créditos         : 2700.00
Total débitos          : 4700.00
Chunk configurado      : 5
Hilos configurados     : 3
```

Durante el monitoreo final del Step se obtuvo:

```text
Leídos       : 9
Escritos     : 7
Omitidos     : 3
Skip READ    : 1
Skip PROCESS : 2
Skip WRITE   : 0
Rollbacks    : 0
```

El archivo posee 10 registros de entrada. El registro con error de parseo se contabiliza como `skipRead`, por lo que el contador `readCount` mostrado por Spring Batch corresponde a 9 lecturas exitosas.

---

# 8. Job 2 - Cálculo de Intereses Mensuales

## Entrada

```text
src/main/resources/data/intereses.csv
```

## Flujo

```text
interesesJob
│
├── limpiarInteresesStep
├── procesarInteresesStep
│   ├── Synchronized Reader
│   ├── CuentaInteresProcessor
│   ├── chunk(5)
│   ├── 3 hilos
│   ├── SkipPolicy
│   ├── SkipListener
│   ├── Retry
│   └── JdbcBatchItemWriter
│
└── resumenInteresesStep
```

## Propuesta de tasas

Las instrucciones no proporcionan tasas específicas, por lo que se definieron para efectos de la propuesta técnica:

```text
Ahorro   : 1% mensual
Préstamo : 2% mensual
```

Fórmulas:

```text
Interés = saldo inicial × tasa
Saldo final = saldo inicial + interés
```

## Reglas y ejemplos

| Cuenta | Regla | Resultado |
|---|---|---|
| `103` | edad faltante | Se omite en PROCESS |
| `104` | saldo faltante | Se omite en PROCESS |
| `105`, tipo `hipoteca` | tipo no válido para cálculo | Se persiste como inválida, interés `0` |
| `101`, ahorro | tasa 1% | Válida |
| `102`, préstamo | tasa 2% | Válida |

## Salidas

```text
MySQL: intereses_procesados
MySQL: resumen_intereses
CSV  : output/errores_intereses.csv
```

## Resultado real obtenido

```text
Registros persistidos : 6
Registros válidos      : 5
Registros inválidos    : 1
Interés total          : 660.00
Chunk configurado      : 5
Hilos configurados     : 3
```

---

# 9. Job 3 - Generación de Estados de Cuenta Anuales

## Entrada

```text
src/main/resources/data/cuentas_anuales.csv
```

## Flujo

```text
estadosCuentaAnualesJob
│
├── limpiarEstadosCuentaStep
├── procesarMovimientosAnualesStep
│   ├── Synchronized Reader
│   ├── MovimientoAnualProcessor
│   ├── chunk(5)
│   ├── 3 hilos
│   ├── SkipPolicy
│   ├── SkipListener
│   ├── Retry
│   └── JdbcBatchItemWriter
│
├── generarEstadosCuentaStep
└── exportarInformeAuditoriaStep
```

## Reglas y ejemplos

Se admiten los tipos:

```text
deposito
retiro
compra
```

Se valida además la coherencia del signo:

```text
deposito → monto positivo
retiro   → monto negativo
compra   → monto negativo
```

Ejemplos de datos procesados:

| Cuenta | Regla | Resultado |
|---|---|---|
| `103` | descripción faltante | Se omite en PROCESS |
| `105`, fecha `2024/10/01` | formato de fecha inválido | Se omite en READ |
| `107`, monto `0` | monto no puede ser cero | Se persiste como inválida |
| `101`, retiro `-500` | signo coherente | Válido |

## Salidas

```text
MySQL: movimientos_anuales
MySQL: estados_cuenta_anuales
CSV  : output/errores_estados_anuales.csv
CSV  : output/estados_cuenta_anuales.csv
```

## Resultado real obtenido

```text
Movimientos persistidos : 7
Movimientos válidos      : 6
Movimientos inválidos    : 1
Cuentas procesadas       : 6
Saldo neto total         : 6900.00
Chunk configurado        : 5
Hilos configurados       : 3
```

El CSV `output/estados_cuenta_anuales.csv` contiene el consolidado anual para auditoría.

---

# 10. Tolerancia a fallos

Cada proceso posee una `SkipPolicy` propia:

```text
TransaccionSkipPolicy
CuentaInteresSkipPolicy
MovimientoAnualSkipPolicy
```

Estas políticas permiten omitir errores controlados, incluyendo excepciones de negocio y `FlatFileParseException`, con un límite de seguridad de 10 omisiones.

Los Steps principales también configuran:

```text
retryLimit = 3
```

para errores transitorios de acceso a datos (`TransientDataAccessException`).

Los errores no se pierden. Los `SkipListener` generan:

```text
output/errores_transacciones.csv
output/errores_intereses.csv
output/errores_estados_anuales.csv
```

Cada fila indica la etapa (`READ`, `PROCESS` o `WRITE`), el registro afectado y el motivo.

---

# 11. Re-ejecución y JobRepository

Los tres Jobs utilizan:

```java
.incrementer(new RunIdIncrementer())
```

El proyecto utiliza **Spring Batch JDBC**, por lo que la metadata de ejecución se persiste en MySQL. Entre las tablas creadas automáticamente se encuentran:

```text
BATCH_JOB_INSTANCE
BATCH_JOB_EXECUTION
BATCH_JOB_EXECUTION_PARAMS
BATCH_STEP_EXECUTION
BATCH_JOB_EXECUTION_CONTEXT
BATCH_STEP_EXECUTION_CONTEXT
```

Esto permite conservar el historial aunque la aplicación se cierre y vuelva a iniciar.

La prueba de re-ejecución de `transaccionesJob` produjo dos instancias consecutivas:

```text
run.id = 1 → COMPLETED
run.id = 2 → COMPLETED
```

Los resultados de negocio se mantuvieron consistentes en ambas ejecuciones.

---

# 12. Monitoreo y logs de rendimiento

`RendimientoBatchListener` registra información de Job y Step, incluyendo:

```text
estado
duración
registros leídos
registros escritos
registros omitidos
skipRead
skipProcess
skipWrite
commits
rollbacks
parámetros del Job
```

Ejemplo de la segunda ejecución de Transacciones:

```text
RENDIMIENTO STEP
estado       : COMPLETED
duración     : 97 ms
leídos       : 9
escritos     : 7
omitidos     : 3
skipRead     : 1
skipProcess  : 2
skipWrite    : 0
commits      : 2
rollbacks    : 0

RENDIMIENTO JOB
estado       : COMPLETED
duración     : 281 ms
run.id       : 2
```

Estas métricas permiten comprobar estabilidad y observar el comportamiento del procesamiento paralelo sin depender únicamente del estado final del Job.

---

# 13. Persistencia y base de datos

Base utilizada:

```text
bank_batch_db
```

Las tablas de negocio se crean mediante:

```text
src/main/resources/schema.sql
```

Para crear la base inicialmente:

```sql
CREATE DATABASE bank_batch_db
CHARACTER SET utf8mb4
COLLATE utf8mb4_unicode_ci;
```

La metadata de Spring Batch se inicializa mediante:

```properties
spring.batch.jdbc.initialize-schema=always
```

---

# 14. Configuración mínima

Archivo:

```text
src/main/resources/application.properties
```

Configuración principal:

```properties
spring.application.name=bank-batch-migration

spring.datasource.url=jdbc:mysql://localhost:3306/bank_batch_db
spring.datasource.username=root
spring.datasource.password=${DB_PASSWORD}
spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver

spring.batch.jdbc.initialize-schema=always
spring.batch.job.enabled=true
spring.batch.job.name=estadosCuentaAnualesJob

spring.sql.init.mode=always
```

La contraseña no se almacena en el repositorio. Se recibe mediante la variable de entorno `DB_PASSWORD`.

---

# 15. Instrucciones de ejecución

## 15.1 Configurar contraseña MySQL

En PowerShell:

```powershell
$env:DB_PASSWORD="CONTRASEÑA_MYSQL"
```

No se debe escribir la contraseña real dentro de `application.properties`.

## 15.2 Compilar

```powershell
.\mvnw.cmd clean compile
```

Resultado esperado:

```text
BUILD SUCCESS
```

## 15.3 Ejecutar un Job específico

### Transacciones

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--spring.batch.job.name=transaccionesJob"
```

### Intereses

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--spring.batch.job.name=interesesJob"
```

### Estados anuales

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--spring.batch.job.name=estadosCuentaAnualesJob"
```

También puede modificarse `spring.batch.job.name` en `application.properties` y ejecutar:

```powershell
.\mvnw.cmd spring-boot:run
```

Una ejecución correcta termina con:

```text
status: [COMPLETED]
```

## 15.4 Re-ejecutar

Al ejecutar nuevamente el mismo comando, `RunIdIncrementer` obtiene el siguiente `run.id` utilizando el historial almacenado por Spring Batch JDBC.

No es necesario editar manualmente `run.id`.

---

# 16. Evidencias incluidas

La carpeta `evidencias/` contiene las evidencias organizadas por proceso.

## Transacciones

```text
01_transacciones_paralelismo_tolerancia.png
02_transacciones_skip_listener.png
03_transacciones_resumen_completed.png
04_transacciones_persistencia_mysql.png
05_transacciones_errores_omitidos.png
```

Estas evidencias muestran paralelismo, transformación, `SkipPolicy`, `SkipListener`, continuidad, resumen, persistencia y archivo de errores.

## Intereses

```text
06_intereses_paralelismo_skip.png
07_intereses_resumen_completed.png
08_intereses_persistencia_mysql.png
09_intereses_errores_omitidos.png
```

Estas evidencias muestran los tres hilos, errores estructurales, cuenta inválida de negocio, persistencia y continuidad hasta `COMPLETED`.

## Estados anuales

```text
10_estados_paralelismo_skip.png
11_estados_resumen_completed.png
12_estados_movimientos_mysql.png
13_estados_consolidados_mysql.png
14_estados_errores_omitidos.png
15_estados_informe_csv.png
```

Estas evidencias permiten seguir el flujo desde la lectura de movimientos hasta el consolidado por cuenta y el informe de auditoría.

## Re-ejecución y rendimiento

```text
16_transacciones_re_ejecucion_mysql.png
17_monitoreo_rendimiento_re_ejecucion.png
```

La evidencia 16 demuestra dos Job Instances persistidas (`run.id=1` y `run.id=2`) con estado `COMPLETED`. La evidencia 17 muestra métricas del listener de rendimiento y el parámetro `run.id=2`.

---

# 17. Resultados consolidados

| Job | Persistidos | Válidos | Inválidos / anomalías | Omisiones controladas | Estado |
|---|---:|---:|---:|---:|---|
| Transacciones | 7 | 5 | 2 anomalías | 3 | `COMPLETED` |
| Intereses | 6 | 5 | 1 inválido | 2 | `COMPLETED` |
| Estados anuales | 7 movimientos | 6 | 1 inválido | 2 | `COMPLETED` |

Los errores controlados no detuvieron la ejecución completa y fueron registrados para auditoría.

---

# 18. Decisiones de diseño

- Se eligió `chunk(5)` porque es el tamaño requerido para la actividad y permite procesar lotes pequeños sin cargar todos los registros en memoria.
- Se limitó el `ThreadPoolTaskExecutor` a exactamente **3 hilos** para cumplir el requisito de escalamiento sin crear hilos adicionales innecesarios.
- Los Readers se sincronizan para mantener seguridad al compartir el acceso al CSV entre hilos.
- Los errores estructurales se omiten mediante políticas; los errores de negocio que conviene auditar se pueden persistir marcados como inválidos o anómalos.
- Los `SkipListener` mantienen un registro externo de cada omisión.
- Los errores transitorios de base de datos pueden reintentarse hasta 3 veces.
- `RunIdIncrementer` y el repositorio JDBC permiten nuevas ejecuciones conservando el historial.
- El listener de rendimiento permite observar tiempos, skips, commits y rollbacks para evaluar estabilidad.

---

## Estado final

Los tres procesos del Banco XYZ fueron ejecutados correctamente con procesamiento paralelo, chunks de tamaño 5, tolerancia a fallos, políticas personalizadas, listeners, reintentos, persistencia MySQL, re-ejecución mediante JobRepository JDBC y monitoreo de rendimiento.
