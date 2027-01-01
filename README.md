# Postgres changes to an Iceberg lakehouse, with Kafka and Flink

Two ways to bring live data into Apache Iceberg tables, side by side. First, every insert, update and delete in Postgres becomes a Kafka message, and the Iceberg sink writes it to a table. Second, a PyFlink job reads two topics of plain JSON and updates two tables by key.

![Database changes and JSON messages go through Kafka into Iceberg tables that Trino can query](figures/overview.png)

## 1. Install

Needed: Docker with Compose v2, Java 17, Maven, `zip`, `unzip`, and Python 3.10.
MinIO and an Iceberg REST catalog such as Lakekeeper must already run; see
[Minimal-Lakehouse](https://github.com/thanminh24/Minimal-Lakehouse).

```bash
git clone https://github.com/thanminh24/Flink-Stream.git
cd Flink-Stream
touch .env             # Compose needs the file; it may stay empty
./dependencies.sh      # downloads the connectors with Maven
```

## 2. Settings

Addresses starting with `192.0.2.` are reserved for examples and lead nowhere.
The logins are the public defaults of each tool.

| What | Where |
| --- | --- |
| Catalog and MinIO address, key and secret for the sink | `kafka/config/connect-iceberg-sink.json` |
| The same for the Flink job | `flink/jobs/flink_json_to_iceberg.py` |
| Postgres login | `docker-compose.yaml` and `kafka/config/connect-postgres-source.json` |
| Trino address | `snapshot_mgmt.py` |

`test_cdc.py` also reads `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`POSTGRES_DB` and `KAFKA_BOOTSTRAP_SERVERS`.

## 3. Run

```bash
./setup.sh             # starts the containers, connectors and Flink job
```

Check it, then send test data:

```bash
curl -s http://localhost:8083/connectors/dbz-pg-source/status
curl -s http://localhost:8083/connectors/iceberg-sink/status
pip install psycopg2-binary kafka-python requests
python3 test_cdc.py            # add --bulk for 100 rows
```

The Flink page is at http://localhost:8081. With Trino:

```sql
SELECT * FROM iceberg.cdc.account_json ORDER BY ts DESC LIMIT 10;
```

## 4. Code layout

```text
dependencies.sh     fills kafka/plugins/ and flink/plugins/
setup.sh            starts everything in the right order
flink/jobs/         the Flink job
kafka/config/       settings of the connectors
postgres/scripts/   sample tables and rows
test_cdc.py         sends test data
snapshot_mgmt.py    removes old Iceberg snapshots; needs the trino package
```

## Known limits

- This is a proof of concept from October 2025. It was not started again when
  the repo was cleaned for publishing; only the Compose file and scripts were
  checked.
- One Kafka broker and one Flink worker, all on one computer.

## License

[MIT](LICENSE)
