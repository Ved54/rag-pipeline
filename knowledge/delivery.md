{"doc":"delivery","revision":1,"dag_id":"ingest_minio_files","retired":false}
## Missing file and delivery contract
Check sales-landing under dt=<date>/format=<format>/. Required filenames are csv/orders.csv, json/orders.json, parquet/orders.parquet, psv/orders.txt and xlsx/orders.xlsx. The pipe-delimited PSV file uses a .txt extension. Check the exact key and logical date before contacting the supplier.
## Discovery and retry
The discover_formats task lists expected keys before expanding mapped ingestion. If any file is absent, discovery raises ValueError and can retry three times with exponential backoff. No mapped output is expected from an incomplete discovery. A later complete listing cannot establish upload time or who restored a file.
## Expected Bronze volume
The synthetic producer sends 25 ordinary and three deliberately dirty rows per format. Five files normally yield 140 Bronze rows before quarantine. Exact retransmissions can add rows. This contract excludes the API and partner feeds. Compare the summary against mapped outputs for the selected run.
