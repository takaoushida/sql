create or replace table securities_report_dev.split_list as
with
split_tb as(
    select
        *,
        split_stock_amount / exist_stock_amount + 1 as split_rate,
        false as omit_flg,
        false as check_flg,
    from
        `jpx.stock_split_*`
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
    select --決算短信の補完と即時性のため入れているが、分割比率にノイズが多いのでmufgを正とする。mufgは遅延はあるが正確
        t1.stock_code,
        t1.split_date,
        t1.split_rate,
        --'split' as type, 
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
        --'mufg' as type
    from
        jpx.mufg_split_data --非定常更新のため定期的に実行すること
)
select 
    * 
from 
    split_list
where 
    split_date is not null