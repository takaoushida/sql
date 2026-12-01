--このファイルはprdと全く同一
with
split_tb as(--split_date以降の最初の日=翌営業日のみにする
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
min_dt_tb as(
    select
        stock_code,
        min(date) as min_dt
    from
        stock_data.tokyo_01
    group by 1
)
select
    t1.*
from
    refine_split_tb as t1
left join 
    jpx.mufg_split_data as t2
    on t1.stock_code = t2.stock_code and t1.split_date = t2.split_date
left join
    min_dt_tb as t3
    on t1.stock_code = t3.stock_code
where
  t2.stock_code is null and t1.split_date >= min_dt and omit_flg is false
  and t1.release_date < current_date('Asia/Tokyo')
order by 1,2,3


/*
mufgが正のため、othersにしかない日付が存在していてはいけない
stock_splitの確認
select
    *,
    split_stock_amount / exist_stock_amount + 1 as split_rate,
from
    `jpx.stock_split_*`

mufgの確認
select * from jpx.mufg_split_data where stock_code = '1429'

othersをまとめて確認する場合は以下
--mufgは毎日更新するわけではないので定期的に確認すること
*/