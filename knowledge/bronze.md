{"doc":"bronze","revision":1,"dag_id":"*","retired":false}
## Invalid timestamps and null values
Bronze converts timestamps to UTC. An invalid timestamp becomes null during normalization. The original string remains in the restricted sales warehouse for investigation. A null counter alone cannot tell you the total quarantined because a row can violate several rules.
## Quarantine and financial impact
Inspect raw.quarantine_orders for rejected rows by delivery date and source. Confirm publication in raw.load_history before consulting Gold. Group revenue by currency. A missing delivery does not establish lost revenue.
