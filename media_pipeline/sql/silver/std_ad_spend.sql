-- Marketing corrects a past day by repeating it in a later file, so the newest file wins.
with latest as (
    select *
    from bronze.ad_spend
    qualify row_number() over (partition by date, campaign_id order by source_file desc) = 1
)

select
    s.date as spend_date
    , s.campaign_id
    , c.campaign_name
    , lower(trim(c.platform)) as platform
    , case
        when lower(trim(c.platform)) = 'google' then 'search'
        when lower(trim(c.platform)) in ('facebook', 'instagram', 'tiktok') then 'social'
    end as traffic_channel
    , s.impressions
    , s.clicks
    , s.spend_idr
from latest as s
left join bronze.ad_campaigns as c
    on s.campaign_id = c.campaign_id
