# Trial-end cleanup

Teardown of everything the GCP-native Hadoop-to-Lakehouse project creates.

Historical Databricks teardowns (2026-10-20 and 2026-11-11) are complete; the Databricks workspace resources and `gs://moukda-lakehouse-uc` bucket are already removed. The checklist below covers the GCP-native Dataproc Serverless + BigLake Iceberg + BigQuery stack (`gcp-native-lakehouse` branch).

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

- [ ] Delete datasets `lakehouse_bronze`, `lakehouse_silver`, and `lakehouse_gold`
- [ ] Delete the `CLOUD_RESOURCE` connection `biglake_gcs` (also removes its `bqcx-…` service account)

```bash
bq rm -r -f --dataset moukda-lakehouse:lakehouse_bronze
bq rm -r -f --dataset moukda-lakehouse:lakehouse_silver
bq rm -r -f --dataset moukda-lakehouse:lakehouse_gold
bq rm -f --connection moukda-lakehouse.asia-southeast1.biglake_gcs
```

Check: `bq ls --project_id=moukda-lakehouse` lists no lakehouse datasets.

## 2. BigLake Iceberg catalog

- [ ] Delete the BigLake Iceberg REST catalog `moukda-lakehouse-data`

```bash
gcloud alpha biglake iceberg catalogs delete moukda-lakehouse-data \
  --project=moukda-lakehouse
```

Check: `gcloud alpha biglake iceberg catalogs list --project=moukda-lakehouse` no longer shows `moukda-lakehouse-data`.

## 3. Dataproc Serverless batches (metadata cleanup, optional)

Dataproc Serverless batches stop billing as soon as they finish; deleting batch records only cleans up console history.

```bash
gcloud dataproc batches list --project=moukda-lakehouse --region=asia-southeast1
```

## 4. Google Cloud Storage

- [ ] Delete `gs://moukda-lakehouse-landing` (landing CSVs)
- [ ] Delete `gs://moukda-lakehouse-data` (Iceberg medallion tables and staged Spark scripts)

```bash
gcloud storage rm -r gs://moukda-lakehouse-landing gs://moukda-lakehouse-data
```

Deleting a bucket also removes its bucket-level IAM bindings. Soft-deleted objects stay recoverable for the default 7 days unless soft-delete is disabled.

Check: `gcloud storage buckets list --project=moukda-lakehouse` lists nothing.

## 5. Service account and local key

- [ ] Delete `airflow-lakehouse@moukda-lakehouse.iam.gserviceaccount.com` (also deletes its keys)
- [ ] Delete the local key file `config/gcp-service-account.json`

```bash
gcloud iam service-accounts delete airflow-lakehouse@moukda-lakehouse.iam.gserviceaccount.com \
  --project=moukda-lakehouse --quiet
rm -f config/gcp-service-account.json
```

Check: `gcloud iam service-accounts list --project=moukda-lakehouse` shows only default GCP service accounts.

## 6. Local machine

- [ ] Stop the Docker stack and delete its volumes (HDFS data, Airflow metadata DB, logs)
- [ ] Optionally remove the custom Airflow image, Python venv, and generated seed data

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
