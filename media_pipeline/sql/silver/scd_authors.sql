-- SCD Type 2. Unlike the other files this one updates a table that already exists,
-- because the history cannot be rebuilt from the source.
create table if not exists silver.scd_authors (
    author_id bigint
    , author_name varchar
    , email varchar
    , author_type varchar
    , is_deleted boolean
    , valid_from timestamptz
    , valid_to timestamptz
    , is_current boolean
);

create or replace temp view authors_now as
select author_id, author_name, email, author_type, deleted_at is not null as is_deleted
from silver.std_authors;

create or replace temp view authors_known as
select author_id, author_name, email, author_type, is_deleted
from silver.scd_authors
where is_current;

-- EXCEPT treats two NULLs as equal, so a change to or from NULL is noticed.
update silver.scd_authors
set valid_to = now(), is_current = false
where is_current
    and author_id in (select author_id from (from authors_known except from authors_now));

insert into silver.scd_authors
select *, now(), null, true
from (from authors_now except from authors_known);
