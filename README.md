Yet another ETL.

Using **data-highway**, you can convert your data to multiple data types or send them to other tools.
The actual supported data types are : **JSON**, **CSV**, **PARQUET**, **AVRO**, **ORC** , **XML** and **XLSX**.
**Data Highway** interacts as well with **Cassandra**, **Elasticsearch**, **Postgres** and **Kafka**, using multiple modes.

For example, **Data Highway** allows you to :
  - interact with different technologies through a user-friendly **RESTful API**
  - produce **PARQUET**(avro, csv, json, orc or xlsx) files into a **Kafka** topic
  - index **AVRO**(parquet, csv, json or xlsx) files into an **Elasticsearch** index
  - insert **XLSX**(avro, csv, json or parquet) files into a **Cassandra** Table
  - convert **CSV**(avro, parquet, json, orc or xlsx) files to **JSON**(avro, csv, parquet, orc or xlsx)
  - convert or send files located in your **Local File System** or in **HDFS**

In short, **Data Highway** supports the following data flow :
![image](https://github.com/ghazi-naceur/data-highway/blob/master/src/main/resources/screenshots/data-highway_data-flow.png?raw=true)

**Environment :**

- Docker 20.10.2
- Docker compose 1.25.0
- JDK 21 (17 also works). Spark on Java 17+ needs the JDK internals opened: `sbt test`/`sbt run` add the
  `--add-opens` flags themselves (see `sparkJavaOptions` in `build.sbt`); pass the same flags to `java` when running the jar
- Scala 3.7.4 (Spark and Kafka, which have no Scala 3 build, are used through their Scala 2.13 jars; Spark 4.0 cannot run on Scala 3.8+)
- Spark 4.0.5
- Elasticsearch 7.17 or 8.x (tested with 7.17.28 and 8.19.26)
- Cassandra 4.0.0
- Kafka 2.1 or later, 4.x included (client 3.9.2: Spark's Kafka connector cannot run on Kafka 4 clients)
- PostgreSQL 15 or later (tested with 15 and 19; JDBC driver 42.7.15)

## Table of contents :
* [A- Getting started](#A--getting-started)
    * [1- Run data-highway jar](#1--run-data-highway-jar)
    * [2- Run data-highway Docker Image](#2--run-data-highway-docker-image)
* [B- Routes](#B--routes)
    * [1- Request format](#1--request-format)
    * [2- Responses](#2--responses)
* [C- Samples](#C--samples)
  * [I- File as an input](#I--file-as-an-input)
      * [1- File to File](#1--file-to-file)
      * [2- File to Kafka](#2--file-to-kafka)
          * [a- File to Kafka using Kafka Producer](#a--file-to-kafka-using-kafka-producer)
          * [b- File to Kafka using Spark Kafka Connector](#b--file-to-kafka-using-spark-kafka-connector)
      * [3- File to Postgres](#3--file-to-postgres)
      * [4- File to Cassandra](#4--file-to-cassandra)
      * [5- File to Elasticsearch](#5--file-to-elasticsearch)
  * [II- Kafka as an input](#II--kafka-as-an-input)
      * [1- Kafka to File](#1--kafka-to-file)
          * [a- Consumer with continuous poll to File](#a--consumer-with-continuous-poll-to-file)
          * [b- Consumer with Kafka Streams to File](#b--consumer-with-kafka-streams-to-file)
          * [c- Spark Kafka Connector to File](#c--spark-kafka-connector-to-file)
      * [2- Kafka to Kafka](#2--kafka-to-kafka)
          * [a- Kafka Streams](#a--kafka-streams)
          * [b- Spark Kafka Streaming Connector](#b--spark-kafka-streaming-connector)
      * [3- Kafka to Postgres](#3--kafka-to-postgres)
          * [a- Consumer with continuous poll to Postgres](#a--consumer-with-continuous-poll-to-postgres)
          * [b- Consumer with Kafka Streams to Postgres](#b--consumer-with-kafka-streams-to-postgres)
          * [c- Spark Kafka Connector to Postgres](#c--spark-kafka-connector-to-postgres)
      * [4- Kafka to Cassandra](#4--kafka-to-cassandra)
          * [a- Consumer with continuous poll to Cassandra](#a--consumer-with-continuous-poll-to-cassandra)
          * [b- Consumer with Kafka Streams to Cassandra](#b--consumer-with-kafka-streams-to-cassandra)
          * [c- Spark Kafka Connector to Cassandra](#c--spark-kafka-connector-to-cassandra)
      * [5- Kafka to Elasticsearch](#5--kafka-to-elasticsearch)
          * [a- Consumer with continuous poll to Elasticsearch](#a--consumer-with-continuous-poll-to-elasticsearch)
          * [b- Consumer with Kafka Streams to Elasticsearch](#b--consumer-with-kafka-streams-to-elasticsearch)
          * [c- Spark Kafka Connector to Elasticsearch](#c--spark-kafka-connector-to-elasticsearch)
      * [6- Kafka Admin Operations](#6--kafka-admin-operations)
          * [a- Topic creation](#a--topic-creation)
          * [b- Topic deletion](#b--topic-deletion)
          * [c- Topic list](#c--topics-list)
  * [III- Postgres as an input](#III--postgres-as-an-input)  
      * [1- Postgres to File](#1--postgres-to-file)
      * [2- Postgres to Kafka](#2--postgres-to-kafka)
          * [a- Postgres to Kafka using Kafka Producer](#a--postgres-to-kafka-using-kafka-producer)
          * [b- Postgres to Kafka using Spark Kafka Connector](#b--postgres-to-kafka-using-spark-kafka-connector)
      * [3- Postgres to Postgres](#3--postgres-to-postgres)
      * [4- Postgres to Cassandra](#22--postgres-to-cassandra)
      * [5- Postgres to Elasticsearch](#5--postgres-to-elasticsearch)
  * [IV- Cassandra as an input](#IV--cassandra-as-an-input)
      * [1- Cassandra to File](#1--cassandra-to-file)
      * [2- Cassandra to Kafka](#2--cassandra-to-kafka)
          * [a- Cassandra to Kafka using Kafka Producer](#a--cassandra-to-kafka-using-kafka-producer)
          * [b- Cassandra to Kafka using Spark Kafka Connector](#b--cassandra-to-kafka-using-spark-kafka-connector)
      * [3- Cassandra to Postgres](#3--cassandra-to-postgres)
      * [4- Cassandra to Cassandra](#4--cassandra-to-cassandra)
      * [5- Cassandra to Elasticsearch](#5--cassandra-to-elasticsearch)   
  * [V- Elasticsearch as an input](#V--elasticsearch-as-an-input)      
      * [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries)
      * [1- Elasticsearch to File](#1--elasticsearch-to-file)
      * [2- Elasticsearch to Kafka](#2--elasticsearch-to-kafka)
          * [a- Elasticsearch to Kafka using Kafka Producer](#a--elasticsearch-to-kafka-using-kafka-producer)
          * [b- Elasticsearch to Kafka using Spark Kafka Connector](#b--elasticsearch-to-kafka-using-spark-kafka-connector)
      * [3- Elasticsearch to Postgres](#3--elasticsearch-to-postgres)
      * [4- Elasticsearch to Cassandra](#4--elasticsearch-to-cassandra)
      * [5- Elasticsearch to Elasticsearch](#5--elasticsearch-to-elasticsearch)
      * [6- Elasticsearch Admin Operations](#6--elasticsearch-admin-operations)
          * [a- Index creation](#a--index-creation)
          * [b- Index mapping](#b--index-mapping)
          * [c- Index deletion](#c--index-deletion)    
      

* [D- Scheduling](#D--scheduling)

# A- Getting started:

## 1- Run data-highway jar:

1- Download the latest **zip** release file of **Data Highway** from the [data-highway releases](https://github.com/ghazi-naceur/data-highway/releases)

2- Unzip your **Data Highway** zip release file

3- Enter the unzipped folder 

4- Set the configurations in the **application.conf** and **logback.xml** files
  - **application.conf**:
```hocon
spark {
  app-name = your-app-name // The name you can give to your Spark app (you can change it as you want)
  master-url = "local[*]" // your spark app host (leave it as is)
  generate-success-file = false // Specify if we want to generate a SUCCESS file after processing data or not
  log-level = warn // The Spark log level: info, warn or error
}

elasticsearch {
  host = "your-elacticsearch-host" // eg: "http://localhost"
  port = "your-elasticsearch-port" // eg: "9200"
}

hadoop {
  host = "your-hadoop-host" // eg: "hdfs://localhost"
  port = "your-hadoop-port" // eg: "9000"
}

cassandra {
  host = "your-cassandra-host" // eg: "localhost"
  port = "your-cassandra-port" // eg: "9042" 
  datacenter = "datacenter1" // the Cassandra local datacenter ("datacenter1" in a default install)
}

postgres {
  host = "your-postgres-host" // eg: "jdbc:postgresql://localhost"
  port = "your-postgres-port" // eg: "5432"
  user = "your-postgres-user" // eg: "admin" 
  password = "your-postgres-password" // eg: "admin"
}

app {
  tmp-work-dir = "/tmp/data-highway-playground" // Specify the temporary folder used to compute intermediate dataset.
                                                // You need want to specify a folder that exposes enough ACLs for reading and writing.
}
```
- **logback.xml**:
```xml
 <appender name="FILE" class="ch.qos.logback.core.FileAppender">
    <file>logs/data-highway.log</file> // Here you can specify the path of the generated log file
    .......
</appender>

<root level="info"> // Here you can specify the log level 
    <appender-ref ref="STDOUT" />
    <appender-ref ref="FILE" />
</root>
```

5- Run your **data-highway** instance by executing the **start.sh** script :
```shell
chmod +x start.sh
./start.sh
```
![image](https://github.com/ghazi-naceur/data-highway/blob/master/src/main/resources/screenshots/data-highway-banner.png?raw=true "Data Highway Launch Banner")

6- Finally, convert or send data using the data-highway RESTful API. You can find some POSTMAN query samples in the following folder 
[REST queries](https://github.com/ghazi-naceur/data-highway/tree/master/postman). You can import this collection of queries 
in your POSTMAN instance. You will find more samples here in this documentation in section [C- Samples](#C--samples-)

## 2- Run data-highway Docker Image:

1- Clone this repository

2- Set configurations in the **data-highway/src/main/resources/application.conf** and **data-highway/src/main/resources/logback.xml** files 
(to be mounted in the next step)

3- Specify your mounted volumes in the `docker-compose.yml` file located under `data-highway/docker/rest/generic`
(relative paths start from that folder) and set the image to your data-highway version (located in the release file name).
The image builds from that release's jar and runs it on Java 21; mount your `application.conf` and `logback.xml` at `/app/config`:
```yaml
  app:
    build:
      context: .
      args:
        DATA_HIGHWAY_VERSION: ${version}
    image: data-highway-app:v${version}
    ports:
      - "5555:5555"
    container_name: bungee-gum-app
    volumes:
      - /the-path-to-csv-input-data-located-in-your-host-machine/:/app/data/csv/input
      - /the-path-to-csv-output-data-located-in-your-host-machine/:/app/data/csv/output
      - /the-path-to-csv-processed-data-located-in-your-host-machine/:/app/data/csv/processed
      - ........
      - ........
      - /the-path-to-your-logback-conf-file/logback.xml:/app/config/logback.xml
      - /the-path-to-your-app-config-file/application.conf:/app/config/application.conf
    network_mode: "host"
```
4- Run the `start.sh` script under `data-highway/docker/rest/generic` to generate your Data Highway Docker image.

5- Run your HTTP request. You can find POSTMAN queries samples here : [REST queries](https://github.com/ghazi-naceur/data-highway/tree/master/postman).
You can find as well some data samples [here](https://github.com/ghazi-naceur/data-highway/tree/master/src/test/resources/data).

# B- Routes:

## 1- Request format:

**Data Highway** has two endpoints, both taking a JSON body:

- `POST http://localhost:5555/conversion/route` moves data from an `input` to an `output` (see [C- Samples](#C--samples)).
- `POST http://localhost:5555/conversion/query` runs one admin operation on a Kafka topic or an Elasticsearch index.

### The one rule

Every choice in a request (input and output kind, file format, compression, save mode, Kafka mode, offset, search
query, admin operation) is written the same way:

- a choice **without options** is a plain string: `"json"`, `"local"`, `"append"`, `"earliest"`;
- a choice **with options** is an object with a single key, the choice's name, holding its options:
  `{"csv": {"separator": ";"}}`, `{"file": {"path": "/data/input", "format": "json"}}`;
- a choice with **a single required option** holds that option's value directly:
  `{"spark-kafka-plugin-producer": "localhost:9092"}`, `{"index-deletion": "persons"}`. The tables below name that
  option; writing it out (`{"spark-kafka-plugin-producer": {"brokers": "localhost:9092"}}`) also works.

When all of a choice's options are optional, the bare name works too: `"csv"` is the same as `{"csv": {}}`, and
`"parquet"` writes uncompressed Parquet. Such options are always written out: `{"parquet": {"compression": "gzip"}}`.
Field names are in kebab-case. An unknown field, or an unknown choice, is an error rather than being ignored, so a typo
can't go unnoticed.

A complete route, reading CSV files and writing them as Parquet:
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/csv/input",
      "format": {
        "csv": {
          "separator": ";"
        }
      }
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/parquet/output",
      "format": {
        "parquet": {
          "compression": "snappy"
        }
      }
    }
  },
  "storage": "local",
  "save-mode": "overwrite"
}
```

### Route fields

| Field       | Value                                                          | Needed                                                                 |
|-------------|----------------------------------------------------------------|------------------------------------------------------------------------|
| `input`     | an [input or output](#inputs-and-outputs)                      | always                                                                 |
| `output`    | an [input or output](#inputs-and-outputs)                      | always                                                                 |
| `storage`   | `"local"` (local file system) or `"hdfs"`                      | by routes that read or write files: the [samples](#C--samples) show which |
| `save-mode` | `"overwrite"`, `"append"`, `"error-if-exists"` or `"ignore"`   | by routes that write files or database tables; refused by routes to Elasticsearch or Kafka |

### Inputs and outputs

Each kind can be used both as an `input` and as an `output`:

| Kind            | Options                                                                                                                                                                          |
|-----------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `file`          | `path`: the folder to read from or write to. `format`: a [file format](#file-formats).                                                                                           |
| `postgres`      | `database`, `table`                                                                                                                                                              |
| `cassandra`     | `keyspace`, `table`                                                                                                                                                              |
| `elasticsearch` | `index`. `search-query` (needed when reading): a [search query](#0--elasticsearch-search-queries). `bulk-enabled` (when writing): `true` or `false`, the default.                 |
| `kafka`         | `topic`. `mode`: a [Kafka mode](#kafka-modes), needed by most Kafka routes.                                                                                                      |

### File formats

| Format              | Options                                                                                                         |
|---------------------|-----------------------------------------------------------------------------------------------------------------|
| `"json"`, `"avro"`, `"xlsx"` | none                                                                                                   |
| `"csv"`             | `infer-schema` (default `true`), `header`: whether the first line holds the column names (default `true`), `separator` (default `","`) |
| `"xml"`             | `root-tag`: the tag around all rows, and `row-tag`: the tag of one row. Both are required: `{"xml": {"root-tag": "persons", "row-tag": "person"}}` |
| `"parquet"`         | `compression`: `"snappy"`, `"gzip"` or `"none"` (the default)                                                    |
| `"orc"`             | `compression`: `"snappy"`, `"lzo"`, `"zlib"` or `"none"` (the default)                                          |

Compression only applies when writing. When a `file` is the input, **Data Highway** moves every processed file from
the `input` folder to a `processed` folder, created next to it:

```shell
path/to/data/
        ├── input/
        ├────────dataset-1/person-1.json
        ├─────────────────/person-2.json
        ├────────dataset-2/person-3.json
        .............
        ├── processed/
        ├────────dataset-1/person-1.json
        ├─────────────────/person-2.json
        ├────────dataset-2/person-3.json
```

### Kafka modes

| Mode                                  | Used by                                         | Options                                     |
|---------------------------------------|-------------------------------------------------|---------------------------------------------|
| `pure-kafka-consumer`                 | a Kafka input (continuous poll)                 | `brokers`, `consumer-group`, `offset`       |
| `pure-kafka-streams-consumer`         | a Kafka input (Kafka Streams)                   | `brokers`, `stream-app-id`, `offset`        |
| `spark-kafka-plugin-consumer`         | a Kafka input (Spark Kafka connector)           | `brokers`, `offset`                         |
| `pure-kafka-producer`                 | a Kafka output (Kafka producer)                 | `brokers` only: `{"pure-kafka-producer": "localhost:9092"}` |
| `spark-kafka-plugin-producer`         | a Kafka output (Spark Kafka connector)          | `brokers` only: `{"spark-kafka-plugin-producer": "localhost:9092"}` |
| `pure-kafka-streams-producer`         | Kafka to Kafka (Kafka Streams)                  | `brokers`, `stream-app-id`, `offset`        |
| `spark-kafka-plugin-streams-producer` | Kafka to Kafka (Spark Kafka streaming)          | `brokers`, `offset`                         |

`brokers` is `"host:port"`, for example `"localhost:9092"`. `offset` is `"earliest"` or `"latest"`.

For example: `"mode": {"pure-kafka-consumer": {"brokers": "localhost:9092", "consumer-group": "my-group", "offset": "earliest"}}`.

### Admin operations

The body of `POST /conversion/query` is one operation:

| Operation          | Options                                                         |
|--------------------|-----------------------------------------------------------------|
| `topic-creation`   | `topic`, `brokers`, `partitions`, `replication-factor`          |
| `topic-deletion`   | `topic`, `brokers`                                              |
| `topics-list`      | `brokers` only: `{"topics-list": "localhost:9092"}`              |
| `index-creation`   | `index`, and optionally `mapping`                               |
| `index-mapping`    | `index`, `mapping`                                              |
| `index-deletion`   | `index` only: `{"index-deletion": "persons"}`                    |

`mapping` is the index mapping as a JSON object, `{"properties": {...}}`. A string holding that JSON also works.
See [Kafka Admin Operations](#6--kafka-admin-operations) and
[Elasticsearch Admin Operations](#6--elasticsearch-admin-operations) for examples.

## 2- Responses:

Every response body is JSON:

| Status | When                                                              | Body                                                                                       |
|--------|-------------------------------------------------------------------|--------------------------------------------------------------------------------------------|
| 200    | the route or operation succeeded                                  | a route: `{"input": "...", "output": "..."}`. An index operation: `{"index": "...", "description": "..."}`. A topic operation: `{"topic": "...", "description": "..."}`, or `{"topics": [...], "description": "..."}` for `topics-list`. |
| 400    | the body isn't valid JSON, or isn't a valid request               | `{"error": "Invalid request.", "cause": "input.file.format: unknown file format 'jsn': expected one of 'avro', 'csv', 'json', 'orc', 'parquet', 'xlsx', 'xml'"}` |
| 500    | running the route or operation failed                             | `{"error": "...", "cause": "..."}` (`cause` is left out when there is none)                 |

The `cause` of a 400 starts with where the problem is in the request, such as `input.kafka.mode.pure-kafka-consumer`.

# C- Samples:

The following section provides some samples that you can find here [REST queries](https://github.com/ghazi-naceur/data-highway/tree/master/postman).
You can find some Postman query samples in the following link, and you can import them into your Postman instance 
[REST queries](https://github.com/ghazi-naceur/data-highway/tree/master/postman).

You can find as well some data samples [here](https://github.com/ghazi-naceur/data-highway/tree/master/src/test/resources/data).

## I- File as an input

### 1- File to File:

This a one-time job.

This query will convert `parquet` files to `avro`. all the processed datasets will be moved under the folder `/path/to/data/processed`,
that will be created automatically.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/parquet/input",
      "format": "parquet"
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/avro/output",
      "format": "avro"
    }
  },
  "storage": "local",
  "save-mode": "overwrite"
}
```

### 2- File to Kafka:

This a one-time job.

You can produce data to a Kafka topic using one of these 2 modes : `Pure Kafka Producer` or `Spark Kafka Plugin`. 

#### a- File to Kafka using Kafka Producer:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/avro/input",
      "format": "avro"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-producer": "broker-host:broker-port"
      }
    }
  },
  "storage": "local"
}
```

#### b- File to Kafka using Spark Kafka Connector:

This a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/json/input",
      "format": "json"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-producer": "broker-host:broker-port"
      }
    }
  },
  "storage": "local"
}
```

### 3- File to Postgres:

This a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/csv/input",
      "format": "avro"
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

### 4- File to Cassandra:

This a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/csv/input",
      "format": "avro"
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

### 5- File to Elasticsearch:

This a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "file": {
      "path": "/path/to/data/json/input",
      "format": "json"
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-index",
      "bulk-enabled": false
    }
  },
  "storage": "local"
}
```

## II- Kafka as an input

### 1- Kafka to File:

You can save data in files by triggering one of these 3 modes :
2 Streaming modes by :`Pure Consumer with continuous poll` and `Pure Consumer with Kafka Streams` or
1 Batch mode by `Spark Kafka Connector`.

#### a- Consumer with continuous poll to File:

This is a long-running job. 

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "consumer-group": "your-consumer-group",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/json/input",
      "format": "json"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

#### b- Consumer with Kafka Streams to File:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-streams-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "stream-app-id": "your-app-id",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/parquet/input",
      "format": "parquet"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

#### c- Spark Kafka Connector to File:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/avro/input",
      "format": "avro"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

### 2- Kafka to Kafka:

You can mirror topic by triggering one of these 2 Streaming modes using :`Kafka Streams` or `Spark Kafka Streaming Connector`.

#### a- Kafka Streams:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-input-kafka-topic",
      "mode": {
        "pure-kafka-streams-producer": {
          "brokers": "your-broker-host:your-broker-port",
          "stream-app-id": "your-stream-app-id",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic"
    }
  }
}
```

#### b- Spark Kafka Streaming Connector:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-input-kafka-topic",
      "mode": {
        "spark-kafka-plugin-streams-producer": {
          "brokers": "your-broker-host:your-broker-port",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic"
    }
  }
}
```

### 3- Kafka to Postgres:

You can insert data in Postgres by triggering one of these 3 modes :
2 Streaming modes by :`Pure Consumer with continuous poll` and `Pure Consumer with Kafka Streams` or
1 Batch mode by `Spark Kafka Connector`.

#### a- Consumer with continuous poll to Postgres:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "consumer-group": "your-consumer-group",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

#### b- Consumer with Kafka Streams to Postgres:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-streams-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "stream-app-id": "your-stream-app-id",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

#### c- Spark Kafka Connector to Postgres:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

### 4- Kafka to Cassandra:

You can insert data in Cassandra by triggering one of these 3 modes :
2 Streaming modes by :`Pure Consumer with continuous poll` and `Pure Consumer with Kafka Streams` or 
1 Batch mode by `Spark Kafka Connector`.

#### a- Consumer with continuous poll to Cassandra:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "consumer-group": "your-consumer-group",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "save-mode": "append"
}
```

#### b- Consumer with Kafka Streams to Cassandra:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-streams-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "stream-app-id": "your-stream-app-id",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "save-mode": "append"
}
```

#### c- Spark Kafka Connector to Cassandra:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "save-mode": "append"
}
```

### 5- Kafka to Elasticsearch:

You can index data into Elasticsearch by triggering one of these 3 modes :
2 Streaming modes by :`Pure Consumer with continuous poll` and `Pure Consumer with Kafka Streams` or
1 Batch mode by `Spark Kafka Connector`.

#### a- Consumer with continuous poll to Elasticsearch:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "consumer-group": "your-consumer-group",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

#### b- Consumer with Kafka Streams to Elasticsearch:

This is a long-running job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-streams-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "stream-app-id": "your-stream-app-id",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

#### c- Spark Kafka Connector to Elasticsearch:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-consumer": {
          "brokers": "your-broker-host:your-broker-port",
          "offset": "earliest"
        }
      }
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

### 6- Kafka Admin Operations:

#### a- Topic creation:

`POST http://localhost:5555/conversion/query`
```json
{
  "topic-creation": {
    "topic": "the-topic-name",
    "brokers": "broker-host:broker-port",
    "partitions": 3,
    "replication-factor": 1
  }
}
```

#### b- Topic deletion:

`POST http://localhost:5555/conversion/query`
```json
{
  "topic-deletion": {
    "topic": "the-topic-name",
    "brokers": "broker-host:broker-port"
  }
}
```

#### c- Topics list:

`POST http://localhost:5555/conversion/query`
```json
{
  "topics-list": "broker-host:broker-port"
}
```

## III- Postgres as an input

### 1- Postgres to File:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/json/output",
      "format": "json"
    }
  },
  "save-mode": "append"
}
```

### 2- Postgres to Kafka:

You can produce data to a Kafka topic using one of these 2 modes : `Pure Kafka Producer` or `Spark Kafka Plugin`.

#### a- Postgres to Kafka using Kafka Producer:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic",
      "mode": {
        "pure-kafka-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

#### b- Postgres to Kafka using Spark Kafka Connector:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic",
      "mode": {
        "spark-kafka-plugin-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

### 3- Postgres to Postgres:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

### 4- Postgres to Cassandra:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-output-keyspace",
      "table": "your-output-table"
    }
  },
  "save-mode": "append"
}
```

### 5- Postgres to Elasticsearch:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

## IV- Cassandra as an input

### 1- Cassandra to File:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/json/output",
      "format": "json"
    }
  },
  "save-mode": "append"
}
```

### 2- Cassandra to Kafka:

You can produce data to a Kafka topic using one of these 2 modes : `Pure Kafka Producer` or `Spark Kafka Plugin`.

#### a- Cassandra to Kafka using Kafka Producer:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic",
      "mode": {
        "pure-kafka-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

#### b- Cassandra to Kafka using Spark Kafka Connector:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "output": {
    "kafka": {
      "topic": "your-output-kafka-topic",
      "mode": {
        "spark-kafka-plugin-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

### 3- Cassandra to Postgres:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-input-keyspace",
      "table": "your-input-table"
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

### 4- Cassandra to Cassandra:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-input-keyspace",
      "table": "your-input-table"
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-output-keyspace",
      "table": "your-output-table"
    }
  },
  "save-mode": "append"
}
```

### 5- Cassandra to Elasticsearch:

This is a one-time job.

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

## V- Elasticsearch as an input

### 0- Elasticsearch Search Queries:

When Elasticsearch is the input, its `search-query` selects the documents to send to the output. It follows the
[one rule](#the-one-rule): `"match-all"` has no options, every other query is an object named after the query,
holding its options, or its value directly when it has a single option.
For example, in an input:

```json
{
  "elasticsearch": {
    "index": "persons",
    "search-query": {
      "match": {
        "field": "gender",
        "value": "female"
      }
    }
  }
}
```

**Data Highway** supports these 17 search queries:

a- `match-all`: Every document.
```json
"match-all"
```

b- `match`: Documents whose `field` matches the analyzed `value`.
```json
{
  "match": {
    "field": "field_name",
    "value": "field_value"
  }
}
```

c- `multi-match`: Documents matching any of the given values, in any field.
```json
{
  "multi-match": [
    "value-1",
    "value-2",
    "value-n"
  ]
}
```

d- `term`: Documents whose `field` holds exactly `value`.
```json
{
  "term": {
    "field": "field_name",
    "value": "field_value"
  }
}
```

e- `terms`: Documents whose `field` holds exactly one of the `values`.
```json
{
  "terms": {
    "field": "field_name",
    "values": [
      "value-1",
      "value-2",
      "value-n"
    ]
  }
}
```

f- `common-terms`: Kept for compatibility: Elasticsearch removed `common` terms queries, so this runs a `match` query.
```json
{
  "common-terms": {
    "field": "field_name",
    "value": "field_value"
  }
}
```

g- `query-string`: An Elasticsearch query string, for example `"(value-1) OR (value-2)"`.
```json
{
  "query-string": "(value-1) OR (value-2)"
}
```

h- `simple-string`: An Elasticsearch simple query string, for example `"(value-1) OR (value-2)"`.
```json
{
  "simple-string": "(value-1) OR (value-2)"
}
```

i- `prefix`: Documents whose `field` starts with `value`.
```json
{
  "prefix": {
    "field": "field_name",
    "value": "prefix_value"
  }
}
```

j- `more-like-this`: Documents similar to the `like-texts`, compared on the `fields`.
```json
{
  "more-like-this": {
    "fields": [
      "field-1",
      "field-2",
      "field-n"
    ],
    "like-texts": [
      "value-1",
      "value-2",
      "value-n"
    ]
  }
}
```

k- `range`: Documents whose `field` is between `gte` (greater than or equal) and `lte` (lower than or equal). Both bounds are optional. `range-type` is `"integer"`, `"long"`, `"float"` or `"string"`; bounds can be numbers or strings.
```json
{
  "range": {
    "field": "age",
    "range-type": "integer",
    "gte": 18,
    "lte": 65
  }
}
```

l- `exists`: Documents that have a value in the given field.
```json
{
  "exists": "field_name"
}
```

m- `wildcard`: Documents whose `field` matches a wildcard pattern (`*` and `?`).
```json
{
  "wildcard": {
    "field": "field_name",
    "value": "wild*card"
  }
}
```

n- `regex`: Documents whose `field` matches a regular expression. Use it on fields indexed as `keyword`.
```json
{
  "regex": {
    "field": "field_name",
    "value": "regex_value.*"
  }
}
```

o- `fuzzy`: Documents whose `field` is close to `value` (typos allowed).
```json
{
  "fuzzy": {
    "field": "field_name",
    "value": "field_value"
  }
}
```

p- `ids`: Documents with these ids.
```json
{
  "ids": [
    "id-1",
    "id-2",
    "id-n"
  ]
}
```

q- `bool-match-phrase`: Combines `match` phrases on several fields. `bool-filter` is `"must"`, `"must-not"` or `"should"`.
```json
{
  "bool-match-phrase": {
    "bool-filter": "must",
    "fields": [
      {
        "field": "field_name-1",
        "value": "field_value-1"
      },
      {
        "field": "field_name-2",
        "value": "field_value-2"
      }
    ]
  }
}
```

### 1- Elasticsearch to File:

This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the 
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "file": {
      "path": "/path/to/data/json/output",
      "format": "json"
    }
  },
  "storage": "local",
  "save-mode": "append"
}
```

### 2- Elasticsearch to Kafka:

#### a- Elasticsearch to Kafka using Kafka Producer:


This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "pure-kafka-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

#### b- Elasticsearch to Kafka using Spark Kafka Connector:

This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "kafka": {
      "topic": "your-kafka-topic",
      "mode": {
        "spark-kafka-plugin-producer": "your-broker-host:your-broker-port"
      }
    }
  }
}
```

### 3- Elasticsearch to Postgres:

This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "postgres": {
      "database": "your-database",
      "table": "your-table or your-schema.your-table"
    }
  },
  "save-mode": "append"
}
```

### 4- Elasticsearch to Cassandra:

This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "cassandra": {
      "keyspace": "your-keyspace",
      "table": "your-table"
    }
  },
  "save-mode": "append"
}
```

### 5- Elasticsearch to Elasticsearch:

This is a one-time job. See section [0- Elasticsearch Search Queries](#0--elasticsearch-search-queries) to fill in the
`search-query` property for your Search Query:

`POST http://localhost:5555/conversion/route`
```json
{
  "input": {
    "elasticsearch": {
      "index": "your-input-elasticsearch-index",
      "bulk-enabled": false,
      "search-query": {
        "match": {
          "field": "gender",
          "value": "female"
        }
      }
    }
  },
  "output": {
    "elasticsearch": {
      "index": "your-output-elasticsearch-index",
      "bulk-enabled": false
    }
  }
}
```

### 6- Elasticsearch Admin Operations:

#### a- Index creation:

`POST http://localhost:5555/conversion/query`
```json
{
  "index-creation": {
    "index": "index-name",
    "mapping": {
      "properties": {
        "name": {
          "type": "text"
        },
        "age": {
          "type": "integer"
        },
        "email": {
          "type": "keyword"
        }
      }
    }
  }
}
```
`mapping` is optional. It is the index mapping, `{"properties": {...}}`, as a JSON object (a string holding the same JSON also works).

#### b- Index mapping:

`POST http://localhost:5555/conversion/query`
```json
{
  "index-mapping": {
    "index": "index-name",
    "mapping": {
      "properties": {
        "name": {
          "type": "text"
        },
        "age": {
          "type": "integer"
        },
        "email": {
          "type": "keyword"
        }
      }
    }
  }
}
```
It adds a mapping for an existing index.

#### c- Index deletion:

`POST http://localhost:5555/conversion/query`
```json
{
  "index-deletion": "index-name"
}
```

# D- Scheduling:

Under the `data-highway/airflow/dags` folder, you will find some Airflow DAG samples, that can help you to automate your data-highway application with Airflow. 