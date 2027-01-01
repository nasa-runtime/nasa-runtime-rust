CREATE INDEX IF NOT EXISTS outbox_aggregate_dispatchable_idx
    ON outbox_event (aggregate_type COLLATE "C", aggregate_id COLLATE "C", id)
    WHERE NOT dispatched AND NOT dead;
