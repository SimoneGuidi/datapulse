# DataPulse

**Pipeline dati end-to-end**: Apache Spark (Scala) elabora un dataset CSV di vendite, produce aggregazioni JSON, e una dashboard Flask le visualizza nel browser con grafici interattivi.

---

## Cosa fa

DataPulse simula il flusso tipico di una pipeline dati in produzione:

1. **Input**: 1200 ordini sintetici in CSV (FY 2024)
2. **Processing**: un job Spark legge il CSV, calcola aggregazioni (fatturato per categoria, per mese, per regione, top 10 prodotti) e scrive i risultati in JSON
3. **Presentation**: una dashboard Flask legge i JSON e li mostra con grafici Chart.js

Il pattern è lo stesso usato in produzione su larga scala — cambia solo la scala: il CSV diventa un topic Kafka, Spark gira su un cluster EMR/Databricks, i JSON diventano tabelle Parquet su S3, e Flask diventa un BI tool come Superset.

---

## Architettura

```
┌─────────────────────────────────────────────────────────────────┐
│                        Docker Compose                           │
│                                                                 │
│  ┌──────────────────────────┐    ┌────────────────────────────┐ │
│  │   spark-processor        │    │   flask-dashboard          │ │
│  │   (Scala / JVM)          │    │   (Python / Flask)         │ │
│  │                          │    │                            │ │
│  │  sales.csv ──► Spark ───►│    │◄─── /api/data ◄─── JSON   │ │
│  │               DataFrame  │    │          │                 │ │
│  │               API        │    │     Chart.js               │ │
│  └──────────┬───────────────┘    └────────────────────────────┘ │
│             │         VOLUME CONDIVISO  ▲                        │
│             │         ./data/output/   │                         │
│             └─────────────────────────┘                         │
└─────────────────────────────────────────────────────────────────┘

CSV → Spark (Scala) → JSON → Flask (Python) → Browser
```

I due container non si parlano direttamente: Spark scrive i JSON in `data/output/`, Flask li legge. Il filesystem condiviso è il contratto tra i due servizi.

---

## Perché queste scelte tecnologiche

**Apache Spark invece di pandas**
Spark dimostra padronanza dell'API standard nei sistemi Big Data enterprise. Con dati reali su cluster YARN o Kubernetes il codice rimane identico — basta cambiare il master URL. Pandas non scala oltre una singola macchina.

**Scala invece di PySpark**
Scala è il linguaggio nativo di Spark: nessun overhead di serializzazione Python–JVM, tipizzazione forte che previene errori di schema a runtime. È lo standard negli ambienti Big Data enterprise (Databricks, LinkedIn, Airbnb usano prevalentemente Scala per i job critici).

**Flask invece di un framework Scala (Play)**
Flask è il presentation layer, Scala è il processing layer. Python con Jinja2 + Chart.js è molto più veloce da sviluppare per dashboard leggere, e non ha senso un framework reactive per servire 5 route statiche.

**Docker Compose invece di script bash**
Riproducibilità totale: chiunque con Docker Desktop ottiene lo stesso ambiente indipendentemente dal SO o dalle versioni locali di Java/SBT/Python. È lo standard DevOps per ambienti multi-servizio.

**JSON come formato intermedio**
Human-readable (debuggabile con `cat`), universale, sufficiente per questo volume di dati. In produzione si userebbe Parquet (binario, compresso, schema-aware), ma JSON riduce il friction durante sviluppo e debugging.

---

## Come funziona il codice

### DataPulseProcessor.scala

Il job Spark si avvia con `local[*]` come master (usa tutti i core disponibili, nessun cluster esterno necessario). Legge il CSV con schema inference automatica, poi esegue le aggregazioni come operazioni DataFrame — l'equivalente del `GROUP BY` SQL ma su un'API distribuita.

`shuffle.partitions=4` ottimizza Spark per dataset piccoli: il default è 200, eccessivo per 1200 righe.

La funzione `writeJson` risolve un problema specifico di Spark: il motore scrive nativamente in modalità partitioned (tante cartelle con file `part-*.json`). `coalesce(1)` forza una sola partizione, poi il file viene rinominato al path finale per renderlo leggibile direttamente da Flask.

### app.py

`/api/data` controlla prima l'esistenza di `summary.json` — se Spark non ha ancora terminato, risponde con `{"pipeline_ready": false}` invece di un errore 500. `load_json_lines()` legge i file JSONL di Spark riga per riga, perché Spark scrive ogni record come oggetto JSON separato, non come array.

### index.html

Ogni grafico viene istanziato dopo il fetch a `/api/data`. Se il flag `pipeline_ready` è false, la dashboard mostra un messaggio di attesa invece di grafici vuoti. Le animazioni CSS `fadeIn` su ogni card sono ritardate progressivamente per un effetto cascade.

---

## Struttura del progetto

```
datapulse/
├── docker-compose.yml
├── data/
│   ├── input/
│   │   └── sales.csv              ← 1200 ordini sintetici FY2024
│   └── output/                    ← generato da Spark, letto da Flask
│       ├── revenue_by_category.json
│       ├── revenue_by_month.json
│       ├── revenue_by_region.json
│       ├── top_products.json
│       └── summary.json
├── spark-processor/
│   ├── Dockerfile
│   ├── build.sbt
│   └── src/main/scala/
│       └── DataPulseProcessor.scala
└── flask-dashboard/
    ├── Dockerfile
    ├── requirements.txt
    ├── app.py
    └── templates/
        └── index.html
```

---

## Come avviare

### Con Docker (consigliato)

**Prerequisiti:** Docker Desktop installato e in esecuzione.

```bash
cd datapulse
docker-compose up --build
```

La prima build richiede ~5-10 minuti (SBT scarica le dipendenze Spark, ~300 MB). I run successivi usano la cache Docker e partono in pochi secondi.

**Dashboard:** `http://localhost:5001`

```bash
docker-compose logs -f spark-processor    # segui il log del job Spark
docker-compose logs -f flask-dashboard    # segui il log del server Flask
docker-compose run spark-processor        # rielabora i dati senza riavviare Flask
docker-compose down                       # ferma tutto
```

### Senza Docker

**Prerequisiti:** Java 17, SBT 1.9+, Python 3.11+.

```bash
# 1. Compila ed esegui il job Spark
cd spark-processor
sbt assembly
java -jar target/scala-2.13/datapulse-processor.jar

# 2. Avvia Flask
cd ../flask-dashboard
pip install -r requirements.txt
export OUTPUT_DIR=../data/output
python app.py
```

---

## Dataset

`data/input/sales.csv` — 1200 ordini sintetici, FY 2024:

| Campo | Tipo | Descrizione |
|-------|------|-------------|
| `order_id` | Integer | ID univoco ordine (1–1200) |
| `date` | String | Data ordine (YYYY-MM-DD) |
| `product` | String | Nome prodotto (35 prodotti unici) |
| `category` | String | Laptop / Smartphone / Tablet / Monitor / Accessori |
| `quantity` | Integer | Quantità ordinata (1–5) |
| `unit_price` | Double | Prezzo unitario in EUR |
| `region` | String | Nord / Sud / Centro / Estero |
| `seller` | String | Nome venditore (10 venditori) |

---

*Apache Spark 3.5 + Scala 2.13 + Flask + Chart.js + Docker Compose*
