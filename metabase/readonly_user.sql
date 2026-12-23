-- A read-only login for Metabase. It can read the marts and nothing else.
-- Safe to run again: it only creates the user when it is missing.
-- Run it as the user that dbt uses, because the last command applies to
-- tables that this user creates later (dbt rebuilds the marts on every run).
select 'create role metabase_ro login'
where not exists (select from pg_roles where rolname = 'metabase_ro') \gexec

alter role metabase_ro password :'ro_password';

grant usage on schema marts to metabase_ro;
grant select on all tables in schema marts to metabase_ro;
alter default privileges in schema marts grant select on tables to metabase_ro;
