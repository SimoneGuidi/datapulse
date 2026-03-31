# ============================================================
# DataPulse — Spark Processor Dockerfile
#
# Stage 1 (builder): installa SBT, compila il progetto Scala
#                    e produce un fat-jar tramite sbt-assembly.
# Stage 2 (runtime): JRE minimale che esegue spark-submit
#                    con il jar compilato.
# ============================================================

# ---- Stage 1: Build ----------------------------------------
FROM eclipse-temurin:17-jdk-jammy AS builder

WORKDIR /build

# Installa SBT
RUN apt-get update && apt-get install -y curl gnupg && \
    echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" \
      > /etc/apt/sources.list.d/sbt.list && \
    curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" \
      | apt-key add - && \
    apt-get update && apt-get install -y sbt && \
    rm -rf /var/lib/apt/lists/*

# Copia i file di build prima del codice sorgente per sfruttare
# la cache di Docker: se solo il .scala cambia, SBT non riscarca le dipendenze.
COPY project/ ./project/
COPY build.sbt ./

# Pre-scarica le dipendenze (layer cacheable separatamente)
RUN sbt update

# Copia il sorgente e compila il fat-jar
COPY src/ ./src/
RUN sbt assembly

# ---- Stage 2: Runtime --------------------------------------
FROM eclipse-temurin:17-jre-jammy

WORKDIR /app

# Copia solo il jar prodotto dallo stage di build
COPY --from=builder /build/target/scala-2.13/datapulse-processor.jar ./datapulse-processor.jar

# La cartella data/ viene montata come volume da docker-compose;
# creiamo le directory di destinazione per sicurezza.
RUN mkdir -p /app/data/input /app/data/output

# Esegui il job Spark al lancio del container.
# Spark 3.5 su Java 17 richiede --add-opens per accedere a classi interne
# della JVM (sun.nio.ch, java.nio, ecc.) che il modulo system nasconde di default.
CMD ["java", \
     "--add-opens=java.base/java.lang=ALL-UNNAMED", \
     "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED", \
     "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED", \
     "--add-opens=java.base/java.io=ALL-UNNAMED", \
     "--add-opens=java.base/java.net=ALL-UNNAMED", \
     "--add-opens=java.base/java.nio=ALL-UNNAMED", \
     "--add-opens=java.base/java.util=ALL-UNNAMED", \
     "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED", \
     "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED", \
     "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", \
     "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED", \
     "--add-opens=java.base/sun.security.action=ALL-UNNAMED", \
     "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED", \
     "-cp", "datapulse-processor.jar", \
     "DataPulseProcessor"]
