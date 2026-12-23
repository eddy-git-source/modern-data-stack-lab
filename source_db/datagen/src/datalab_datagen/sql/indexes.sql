-- Secondary indexes, created after the bulk load (faster than maintaining them during COPY).
-- updated_at indexes support watermark-based incremental extraction.

create index if not exists ix_customers_updated_at on bank.customers (updated_at);
create index if not exists ix_accounts_updated_at on bank.accounts (updated_at);
create index if not exists ix_accounts_customer on bank.accounts (customer_id);
create index if not exists ix_cards_updated_at on bank.cards (updated_at);
create index if not exists ix_cards_account on bank.cards (account_id);
create index if not exists ix_transactions_updated_at on bank.transactions (updated_at);
create index if not exists ix_transactions_booking_ts on bank.transactions (booking_ts);
create index if not exists ix_transactions_account on bank.transactions (account_id);
create index if not exists ix_loans_updated_at on bank.loans (updated_at);
create index if not exists ix_fx_rates_updated_at on bank.fx_rates (updated_at);
create index if not exists ix_deleted_records_deleted_at on audit.deleted_records (deleted_at);
