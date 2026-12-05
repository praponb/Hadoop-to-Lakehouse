# Trial-end cleanup

Teardown of everything the GCP-native Hadoop-to-Lakehouse project creates.

Historical Databricks teardowns (2026-10-20 and 2026-11-11) are complete; the Databricks workspace resources and `gs://moukda-lakehouse-uc` bucket are already removed. The checklist below covers the GCP-native Dataproc Serverless + BigLake Iceberg + BigQuery stack (`gcp-native-lakehouse` branch).

- **GCP-native teardown, finished 2026-12-05 (18:04–18:11 Bangkok time):** sections 1, 2, 4, and 5 are done and verified. Locally, `.venv/` and `seed_data/` were removed (the Docker Compose stack was already stopped via `make down`, and Docker Desktop was not running to prune volumes/image). Section 7 (Cloudflare page) was kept on purpose — it is static, free, and has no GCP dependency.

The GCP project `moukda-lakehouse` itself is kept (see *Keep*). Work through the sections in order.

| Where | Resource |
|---|---|
| GCP project | `moukda-lakehouse` (`asia-southeast1`) |
| GCS buckets | `gs://moukda-lakehouse-landing`, `gs://moukda-lakehouse-data` |
| BigLake catalog | `moukda-lakehouse-data` (Iceberg REST catalog) |
| BigQuery | Datasets `lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`; connection `biglake_gcs` |
| IAM | Service account `airflow-lakehouse@moukda-lakehouse.iam.gserviceaccount.com` |
| Cloudflare | Worker `lakehouse-dashboard` on `lakehouse.praponb.com` |

---

## 1. BigQuery

- [x] Delete datasets `lakehouse_bronze`, `lakehouse_silver`, and `lakehouse_gold`
- [x] Delete the `CLOUD_RESOURCE` connection `biglake_gcs` (also removes its `bqcx-…` service account)

```bash
bq rm -r -f --dataset moukda-lakehouse:lakehouse_bronze
bq rm -r -f --dataset moukda-lakehouse:lakehouse_silver
bq rm -r -f --dataset moukda-lakehouse:lakehouse_gold
bq rm -f --connection moukda-lakehouse.asia-southeast1.biglake_gcs
```

Check: `bq ls --project_id=moukda-lakehouse` lists no lakehouse datasets.

## 2. BigLake Iceberg catalog

- [x] Delete the 5 Iceberg tables and 3 namespaces (`lakehouse_bronze`, `lakehouse_silver`, `lakehouse_gold`) inside `moukda-lakehouse-data` (required before deleting the catalog, otherwise `FAILED_PRECONDITION: Catalog … is not empty`)
- [x] Delete the BigLake Iceberg REST catalog `moukda-lakehouse-data`

```bash
for ns_tbl in \
  lakehouse_bronze/orders_raw \
  lakehouse_silver/orders_cleansed \
  lakehouse_silver/orders_quarantine \
  lakehouse_gold/daily_sales_summary \
  lakehouse_gold/customer_ltv; do
  gcloud alpha biglake iceberg tables delete "${ns_tbl#*/}" \
    --namespace="${ns_tbl%/*}" --catalog=moukda-lakehouse-data \
    --project=moukda-lakehouse --quiet
done
for ns in lakehouse_bronze lakehouse_silver lakehouse_gold; do
  gcloud alpha biglake iceberg namespaces delete "$ns" \
    --catalog=moukda-lakehouse-data --project=moukda-lakehouse --quiet
done
gcloud alpha biglake iceberg catalogs delete moukda-lakehouse-data \
  --project=moukda-lakehouse --quiet
```

Check: `gcloud alpha biglake iceberg catalogs list --project=moukda-lakehouse` no longer shows `moukda-lakehouse-data`.

## 3. Dataproc Serverless batches (metadata cleanup, optional)

Dataproc Serverless batches stop billing as soon as they finish; deleting batch records only cleans up console history.

```bash
gcloud dataproc batches list --project=moukda-lakehouse --region=asia-southeast1
```

## 4. Google Cloud Storage

- [x] Delete `gs://moukda-lakehouse-landing` (landing CSVs)
- [x] Delete `gs://moukda-lakehouse-data` (Iceberg medallion tables and staged Spark scripts)

```bash
gcloud storage rm -r gs://moukda-lakehouse-landing gs://moukda-lakehouse-data
```

Deleting a bucket also removes its bucket-level IAM bindings. Soft-deleted objects stay recoverable for the default 7 days unless soft-delete is disabled.

Check: `gcloud storage buckets list --project=moukda-lakehouse` lists nothing.

## 5. Service account and local key

- [x] Delete `airflow-lakehouse@moukda-lakehouse.iam.gserviceaccount.com` (also deletes its keys)
- [x] Delete the local key file `config/gcp-service-account.json`

```bash
gcloud iam service-accounts delete airflow-lakehouse@moukda-lakehouse.iam.gserviceaccount.com \
  --project=moukda-lakehouse --quiet
rm -f config/gcp-service-account.json
```

Check: `gcloud iam service-accounts list --project=moukda-lakehouse` shows only default GCP service accounts.

## 6. Local machine

- [ ] Stop the Docker stack and delete its volumes (HDFS data, Airflow metadata DB, logs) — stack was stopped via `make down`, but Docker Desktop was not running on 2026-12-05 to run `docker compose down -v` or remove `hadoop-to-lakehouse/airflow:2.10.2`
- [x] Remove the Python venv (`.venv`) and generated seed data (`seed_data`)

```bash
docker compose down -v
docker image rm hadoop-to-lakehouse/airflow:2.10.2
rm -rf .venv seed_data
```

## 7. Cloudflare page (optional)

`lakehouse.praponb.com` is a static Cloudflare Worker on the free plan serving `site/public/`. It has no runtime dependency on GCP and costs nothing to leave up. To remove it:

- [ ] Delete the Worker `lakehouse-dashboard` (also removes its custom domain and DNS record)

```bash
cd site && npx wrangler@4.20.0 delete
```

Check: `dig +short lakehouse.praponb.com` returns nothing.

---

## Keep

- The GitHub repo `praponb/Hadoop-to-Lakehouse`
- The GCP project `moukda-lakehouse` itself, unless you want to shut it down too
