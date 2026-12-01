create or replace table securities_report_dev.split_list as
with
--分割率付与パート
--mufgを参照するようにしたためomit
--unnest_others as(--修正後のテーブルをアンネストする
--    select
--        * except(split_data),
--    from
--        others_raw_tb
--    left join
--        unnest(split_data)
--),
--others_code_add as(
--    select
--        t1.*,
--        t2.stock_code
--    from
--        unnest_others as t1
--    inner join
--        base as t2
--        using(xbrl)
--),
split_tb as(--mufgの分割を正とするので先出情報以外は不要
    select
        *,
        split_stock_amount / exist_stock_amount + 1 as split_rate,
        false as omit_flg,
        false as check_flg,
    from
        `jpx.stock_split_*`
    where
        release_date >= date_add(current_date('Asia/Tokyo'),interval - 30 day)
),
refine_split_tb as(
    select
        t1.* except(split_date,split_rate,omit_flg,check_flg),
        coalesce(t2.split_date,t1.split_date) as split_date,
        coalesce(t2.split_rate,t1.split_rate) as split_rate,
        coalesce(t2.omit_flg,t1.omit_flg) as omit_flg,
        coalesce(t2.check_flg,t1.check_flg) as check_flg
    from
        split_tb as t1
    left join
        spreadsheet_link.refine_stock_split as t2
        using(stock_code,release_date)
),
split_list as(--修正後のothers,stock_splitに加えmufgの株式分割履歴も入れる
--mufgは少なくとも決算短信公開日の翌日には更新されていることを確認,一応は株式分割データを取得し続けるが参照はしないようにする
--    select--決算短信に株式分割の有無の記載は義務ではないので抜けが多い,変なところで抜いてしまうこともある
--        t1.stock_code,
--        t1.split_date,
--        t1.split_rate,
--    from
--        others_code_add as t1
--    left join
--        jpx.mufg_split_data as t2
--        on t1.stock_code = t2.stock_code and t1.split_date = t2.split_date
--    where
--        t2.stock_code is null
--    union distinct
    select --決算短信の補完と即時性のため入れているが、分割比率にノイズが多いのでmufgを正とする。mufgは遅延はあるが正確
        t1.stock_code,
        t1.split_date,
        t1.split_rate,
    from
        refine_split_tb  as t1
    left join
        jpx.mufg_split_data as t2
        on t1.stock_code = t2.stock_code and t1.split_date = t2.split_date
    where
        t2.stock_code is null and omit_flg is false and check_flg is false
    union distinct
    select --遅延するが正確
        stock_code,
        split_date,
        split_ratio as split_rate,
    from
        jpx.mufg_split_data 
    union distinct
    select --遅延するが正確
        stock_code,
        union_date as split_date,
        union_ratio as split_rate,
    from
        jpx.mufg_union_data 
)
select 
    * 
from 
    split_list
where 
    split_date is not null