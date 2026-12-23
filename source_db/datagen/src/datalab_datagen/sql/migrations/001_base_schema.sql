-- Base schema of the synthetic banking source (schema version 1).
-- Business tables live in `bank`; technical tables (deletion log, generator state) in `audit`.

create schema if not exists bank;
create schema if not exists audit;

-- --- technical tables -----------------------------------------------------

create table audit.schema_migrations (
    migration_version integer primary key,
    migration_name text not null,
    applied_at timestamptz not null default now()
);

create table audit.datagen_state (
    id integer primary key default 1 check (id = 1),
    seed bigint not null,
    size_profile text not null,
    start_date date not null,
    simulated_date date not null,
    batches_applied integer not null default 0,
    updated_at timestamptz not null default now()
);

-- Hard deletes are captured here so that downstream loads can propagate them.
create table audit.deleted_records (
    deletion_id bigserial primary key,
    table_name text not null,
    record_pk jsonb not null,
    deleted_at timestamptz not null default now()
);

create function audit.set_updated_at() returns trigger
language plpgsql as $$
begin
    if new is distinct from old then
        new.updated_at := now();
    end if;
    return new;
end;
$$;

-- TG_ARGV[0] = primary key column name.
create function audit.log_deletion() returns trigger
language plpgsql as $$
begin
    insert into audit.deleted_records (table_name, record_pk)
    values (tg_table_name, jsonb_build_object(tg_argv[0], to_jsonb(old) -> tg_argv[0]));
    return old;
end;
$$;

-- --- business tables ------------------------------------------------------

create table bank.branches (
    branch_id integer primary key,
    branch_code text not null,
    branch_name text not null,
    city text not null,
    country_code text not null,
    opened_on date not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table bank.customers (
    customer_id bigint primary key,
    first_name text not null,
    last_name text not null,
    birth_date date,
    email text,
    phone text,
    address_line text,
    postal_code text,
    city text,
    country_code text,
    segment text not null,
    kyc_status text not null,
    home_branch_id integer not null references bank.branches (branch_id),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table bank.accounts (
    account_id bigint primary key,
    customer_id bigint not null references bank.customers (customer_id),
    branch_id integer not null references bank.branches (branch_id),
    iban text not null,
    account_type text not null,
    currency text not null,
    status text not null,
    opened_on date not null,
    closed_on date,
    overdraft_limit numeric(18, 2) not null default 0,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table bank.cards (
    card_id bigint primary key,
    account_id bigint not null references bank.accounts (account_id),
    pan_last4 text not null,
    card_type text not null,
    network text not null,
    status text not null,
    issued_on date not null,
    expires_on date not null,
    daily_limit numeric(18, 2) not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

-- card_id has no foreign key on purpose: cards can be purged while their history remains.
create table bank.transactions (
    transaction_id bigint primary key,
    account_id bigint not null references bank.accounts (account_id),
    card_id bigint,
    booking_ts timestamptz not null,
    value_date date not null,
    amount numeric(18, 2) not null,
    currency text not null,
    transaction_type text not null,
    merchant_name text,
    merchant_category text,
    counterparty_iban text,
    status text not null,
    reference text not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table bank.loans (
    loan_id bigint primary key,
    customer_id bigint not null references bank.customers (customer_id),
    account_id bigint not null references bank.accounts (account_id),
    product text not null,
    principal numeric(18, 2) not null,
    currency text not null,
    interest_rate numeric(6, 4) not null,
    start_date date not null,
    maturity_date date not null,
    outstanding_balance numeric(18, 2) not null,
    status text not null,
    days_past_due integer not null default 0,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table bank.fx_rates (
    rate_date date not null,
    base_currency text not null,
    quote_currency text not null,
    rate numeric(18, 8) not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    primary key (rate_date, base_currency, quote_currency)
);

-- --- triggers -------------------------------------------------------------

create trigger trg_branches_updated_at before update on bank.branches
for each row execute function audit.set_updated_at();
create trigger trg_customers_updated_at before update on bank.customers
for each row execute function audit.set_updated_at();
create trigger trg_accounts_updated_at before update on bank.accounts
for each row execute function audit.set_updated_at();
create trigger trg_cards_updated_at before update on bank.cards
for each row execute function audit.set_updated_at();
create trigger trg_transactions_updated_at before update on bank.transactions
for each row execute function audit.set_updated_at();
create trigger trg_loans_updated_at before update on bank.loans
for each row execute function audit.set_updated_at();
create trigger trg_fx_rates_updated_at before update on bank.fx_rates
for each row execute function audit.set_updated_at();

create trigger trg_customers_deleted after delete on bank.customers
for each row execute function audit.log_deletion('customer_id');
create trigger trg_accounts_deleted after delete on bank.accounts
for each row execute function audit.log_deletion('account_id');
create trigger trg_cards_deleted after delete on bank.cards
for each row execute function audit.log_deletion('card_id');
create trigger trg_transactions_deleted after delete on bank.transactions
for each row execute function audit.log_deletion('transaction_id');
create trigger trg_loans_deleted after delete on bank.loans
for each row execute function audit.log_deletion('loan_id');
