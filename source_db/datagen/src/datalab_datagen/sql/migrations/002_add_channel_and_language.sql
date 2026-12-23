-- Schema evolution (version 2): new nullable columns, as an application release would add them.
-- Existing rows keep NULL; rows written afterwards are populated by `datagen mutate`.

alter table bank.transactions add column channel text;
alter table bank.customers add column preferred_language text;
