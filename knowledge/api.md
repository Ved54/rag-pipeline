{"doc":"api","revision":1,"dag_id":"ingest_api_orders","retired":false}
## HTTP 429 rate limits and retries
HTTP 429 or a server error can trigger Airflow backoff. The API DAG allows four retries after the initial attempt. Inspect the actual retry and success events. A configured limit is not an observed retry count. Other 4xx responses are rejected immediately.
## Pagination and API completeness
Check that total_records is positive and consistent on every page. Compare the fetched count with the declared total across all pages. The synthetic API expects 62 distinct rows. A successful API extraction alone does not establish warehouse publication.
