"""Tests for the write step and the SQL models, on small hand-made bronze tables."""

import dagster as dg
import duckdb
import pytest

from media_pipeline import neon_to_duckdb, seaweedfs_to_duckdb
from media_pipeline.definitions import defs
from media_pipeline.sql_assets import upstream_tables
from media_pipeline.warehouse import Warehouse, write

BRONZE = """
create schema bronze;

create table bronze.authors as
select id, name, email, author_type, ts as created_at, ts as updated_at, null::timestamptz as deleted_at
from (values
    (1, ' budi  SANTOSO ', 'budi@example.com', 'staff')
    , (2, 'Budi Santoso', 'BUDI@example.com ', 'contributor')
    , (3, 'Sari', null, 'staff')
) as t(id, name, email, author_type), (select '2025-01-01 00:00+00'::timestamptz as ts);

create table bronze.articles as
select id, title, content, ts as published_at, author_id, ts as created_at, ts as updated_at
    , null::timestamptz as deleted_at
from (values
    (10, 'BERITA  UTAMA', '<p>satu dua&nbsp;tiga</p>', 2)
    , (11, 'Sidang DPRD', 'satu', 99)
    , (12, 'Dihapus', 'satu', 1)
) as t(id, title, content, author_id), (select '2025-01-01 20:00+00'::timestamptz as ts);
-- Enough articles to stay below the 10 percent limit on hard deletes.
insert into bronze.articles
select range, 'Artikel', 'isi', ts, 3, ts, ts, null
from range(100, 120), (select '2025-01-01 20:00+00'::timestamptz as ts);
create table bronze.article_ids as select id from bronze.articles where id != 12;

create table bronze.categories as
select * from (values (1, 'Olahraga', 'olahraga', null), (2, 'Bola', 'bola', 1)) as t(id, name, slug, parent_id);
create table bronze.article_categories as select 10 as article_id, 2 as category_id, true as is_primary;
create table bronze.tags as select 1 as id, 'pemilu' as name;
create table bronze.article_tags as select 10 as article_id, 1 as tag_id;

create table bronze.users as
select 1 as id, 'Nama' as name, 'a@example.com' as email, 'Laki-laki' as gender, 1990 as birth_year
    , ' kota  BANDUNG' as city, '2025-01-01 00:00+00'::timestamptz as created_at, null::timestamptz as deleted_at;

create table bronze.comments as
select 1 as id, 10 as article_id, 1 as user_id, null::bigint as parent_comment_id, ' ok ' as body
    , '2025-01-01 20:00+00'::timestamptz as created_at, null::timestamptz as deleted_at;

create table bronze.page_views as
select id, 10 as article_id, 1 as user_id, session_id, viewed_at::timestamptz as viewed_at, user_agent, referrer
from (values
    (1, 's1', '2025-10-31 18:00+00', 'Mozilla iPhone', 'https://www.google.com/search')
    , (2, 's1', '2025-10-31 18:00+00', 'Mozilla iPhone', 'https://www.google.com/search')
    , (3, 's1', '2025-10-31 18:05+00', 'Mozilla iPhone', null)
    , (4, 's2', '2025-10-31 18:00+00', 'Googlebot/2.1', null)
) as t(id, session_id, viewed_at, user_agent, referrer);

create table bronze.ad_campaigns as
select * from (values ('C1', 'Satu', 'google '), ('C2', 'Dua', 'TikTok')) as t(campaign_id, campaign_name, platform);
create table bronze.ad_spend as
select date::date as date, campaign_id, 100 as impressions, 10 as clicks, spend_idr, source_file
from (values
    ('2025-11-01', 'C1', 500, 'ad_spend_2025-11.csv')
    , ('2025-11-01', 'C1', 900, 'ad_spend_2025-12.csv')
    , ('2025-11-01', 'C2', 300, 'ad_spend_2025-11.csv')
) as t(date, campaign_id, spend_idr, source_file);
"""

MODELS = [
    *neon_to_duckdb.silver,
    *neon_to_duckdb.gold,
    *seaweedfs_to_duckdb.silver,
    *seaweedfs_to_duckdb.gold,
]


class Lab:
    def __init__(self, path: str):
        self.path = path

    def sql(self, query: str):
        with duckdb.connect(self.path) as con:
            con.execute("set timezone = 'UTC'")
            return con.execute(query).fetchall()

    def build(self, *tables: str) -> dg.ExecuteInProcessResult:
        return dg.materialize(
            MODELS,
            selection=[dg.AssetKey(t.split(".")) for t in tables] or None,
            resources={"warehouse": Warehouse(path=self.path)},
            raise_on_error=False,
        )


@pytest.fixture
def lab(tmp_path) -> Lab:
    lab = Lab(str(tmp_path / "test.duckdb"))
    lab.sql(BRONZE)
    return lab


def test_definitions_load():
    dg.Definitions.validate_loadable(defs)


def test_dependencies_come_from_sql():
    sql = "select * from bronze.a -- from bronze.comment\nleft join silver.b using (id) join silver.me using (id)"
    assert upstream_tables("silver.me", sql) == ["bronze.a", "silver.b"]


def test_all_models(lab):
    assert lab.build().success

    # Two registrations of one person become one author, and a missing author becomes Unknown.
    assert lab.sql("select author_key, author_name from gold.dim_authors order by 1") == [
        (-1, "Unknown"), (1, "Budi Santoso"), (3, "Sari"),
    ]
    # Article 12 is gone from the source. 20:00 UTC is already the next day in WIB.
    assert lab.sql("""
        select article_id, title, word_count, author_key, parent_category_name, tags, published_date_wib::varchar
        from gold.dim_articles where article_id < 100 order by 1""") == [
        (10, "Berita Utama", 3, 1, "Olahraga", ["pemilu"], "2025-01-02"),
        (11, "Sidang DPRD", 1, -1, None, [], "2025-01-02"),
    ]
    assert lab.sql("select article_id from silver.cdc_article_hard_deletes") == [(12,)]
    assert lab.sql("select gender, city from gold.dim_users") == [("male", "Kota Bandung")]
    # The duplicate event and the bot are left out.
    assert lab.sql("select page_view_id, traffic_channel from gold.fct_page_views order by 1") == [
        (1, "search"), (3, "direct"),
    ]
    # The later file corrects the spend of C1, and the session falls in November in WIB.
    assert lab.sql("""
        select month::varchar, traffic_channel, spend_idr, sessions, spend_per_session_idr
        from gold.agg_channel_monthly order by 2""") == [
        ("2025-11-01", "search", 900, 1, 900), ("2025-11-01", "social", 300, 0, None),
    ]


def test_mass_disappearance_stops_before_gold(lab):
    assert lab.build().success
    lab.sql("delete from bronze.article_ids")
    assert not lab.build().success
    assert lab.sql("select count(*) from gold.dim_articles") == [(22,)]
    assert lab.sql("select count(*) from silver.cdc_article_hard_deletes") == [(1,)]


def test_unknown_platform_is_reported(lab):
    lab.sql("update bronze.ad_campaigns set platform = 'Threads' where campaign_id = 'C2'")
    result = lab.build("silver.std_ad_spend")
    assert not result.success
    failed = {e.check_name for e in result.get_asset_check_evaluations() if not e.passed}
    assert failed == {"traffic_channel_not_null"}


def test_author_history(lab):
    history = """
        select author_type, email, is_current, valid_to is null
        from silver.scd_authors where author_id = 3 order by valid_from"""
    tables = ("silver.std_authors", "silver.scd_authors")

    assert lab.build(*tables).success
    assert lab.build(*tables).success
    assert lab.sql(history) == [("staff", None, True, True)]

    # A change from NULL counts too.
    lab.sql("update bronze.authors set email = 'sari@example.com' where id = 3")
    assert lab.build(*tables).success
    assert lab.sql(history) == [
        ("staff", None, False, False), ("staff", "sari@example.com", True, True),
    ]


def test_failed_check_keeps_previous_table():
    con = duckdb.connect()
    con.execute("create table t as select 1 as id")
    with pytest.raises(dg.Failure):
        list(write(con, "t", "create or replace table t as select 2 as id", {"bad": "select count(*) from t"}))
    assert con.execute("select id from t").fetchall() == [(1,)]
