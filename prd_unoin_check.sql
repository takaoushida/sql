/*
以下で検出された場合、分割日,分割率をrefine_othersに記載する必要がある
当該stock_codeのlearningを見て配当が最初に下げたrelease_dateのところrefine_othersに書き込む
*/
with
others_split as(
    select
        distinct
        t1.stock_code,
        split_date,
        split_rate
    from
        securities_report_prd.all_others as t1
    left join
        unnest(split_data)
    inner join
        stock_data_mst.ipo_date_tb as t2
        on t1.stock_code = t2.stock_code
    where
        split_date is not null and split_rate < 1
        and 
        split_date >= ipo_date
),
ml_base_joint as(
    select
        t1.stock_code,
        t1.created_at,
        t2.split_date,
        t2.split_rate,
        row_number() over(partition by t1.stock_code,t2.split_date order by t1.created_At) as row_number
    from
        feature_learning_prd.ml_base as t1
    left join
        others_split as t2
        on t1.stock_code = t2.stock_code and t1.created_at >= t2.split_date
),
biz_date as(
    select
        *
    from
        ml_base_joint
    where
        row_number = 1 and split_date between '2015-09-02' and date_add(current_date('Asia/Tokyo'),interval -1 month)   
),
mufg_tb as(
    select
        coalesce(t1.stock_code,t2.stock_code) as stock_code,
        coalesce(t1.union_date,t2.split_date) as split_date,
        coalesce(t1.union_ratio,t2.split_rate) as split_ratio,
        t2.omit_flg,
    from 
        jpx.mufg_union_data as t1
    full outer join
        spreadsheet_link.refine_mufg as t2
        on t1.stock_code = t2.stock_code and t1.union_date = t2.split_date
    where
        coalesce(t1.union_ratio,t2.split_rate) < 1
),
mufg as(
    select
        distinct
        t1.*
    from
        mufg_tb as t1
    inner join
        feature_learning_prd.ml_base as t2
        on t1.stock_code = t2.stock_code
    where
        t1.split_date between '2015-09-02' and date_add(current_date('Asia/Tokyo'),interval -1 month)   
        and omit_flg is null
)
select
    t1.stock_code as mufg_stock_code,
    t1.split_date as mufg_split_date,
    t1.split_ratio as mufg_split_rate,
    t2.stock_code as others_stock_code,
    t2.split_date as others_split_date,
    t2.split_rate as others_split_rate
from
    mufg as t1
full outer join
    biz_date as t2
    on t1.stock_code = t2.stock_code and t1.split_date = t2.split_date and round(t1.split_ratio,4) = round(t2.split_rate,4)
where
    t2.stock_code is null or t1.stock_code is null