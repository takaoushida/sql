create or replace table finance_data.topix_base 
partition by created_at as(
with
tokyo_01 as(
    select
        * except(date),
        cast(date as date) as created_at,
    from
        stock_data.tokyo_01 
),
quartely_report as(
    select
        * ,
        row_number() over(partition by stock_code,period,quarter order by release_date desc,refine_flg desc) as row_number
    from
        securities_report_prd.quartely_report_for_learning
),
quartely_report_max_only as(--最終行のみにする 
    select
        * 
    from
        quartely_report
    where
        row_number = 1
),
quarter_lag_add as(
    select
        * ,
        count(release_date) over(partition by stock_code order by release_date desc) as report_num,
    from
        quartely_report_max_only
),
date_tb as(
    select
        distinct
        created_at,
        min(created_at) over() as min_dt
    from
        tokyo_01
),
pre_confirm_split_tb as(
    select
        t1.* except(split_date),
        t2.created_at,
        row_number() over(partition by stock_code,split_date order by created_at) as split_row_num
    from
        securities_report_prd.split_list as t1
    inner join
        date_tb as t2
        on t1.split_date <= t2.created_at and split_date >= min_dt
),
confirm_split_tb as(--split_date以降の最初の日=翌営業日のみにする
    select
        *,
        created_at as split_date
    from
        pre_confirm_split_tb
    where
        split_row_num = 1
),
split_add as(
    select
        t1.created_at,
        t1.stock_code,
        t1.close,
        t2.join_start_date,
        t2.report_num,
        t2.quarter, 
        t2.stock_amount,     
        t6.split_rate as real_split_rate,--実際の分割日ベースの分割率 split_stock_amount:今回の分割で増加する株式数
        row_number() over(partition by t1.stock_code,t6.split_date order by t1.stock_code) as split_row_num,
        t6.split_date as real_split_date
    from
        tokyo_01 as t1
    left join
        quarter_lag_add as t2
        on t1.stock_code = t2.stock_code and t1.created_at between t2.join_start_date and t2.join_end_date 
    left join
        confirm_split_tb as t6 --stock_split,決算短信,mufgで取得したすべての株式分割日とrate
        on t1.stock_code = t6.stock_code and t1.created_at = t6.split_date
),
quartely_report_add as(--実際の分割日ベースの分割率を翌営業日のみにする,split_row_num=1以外には付与されないがjoinで行が増幅するのでdistinct
    select
        distinct
        * except(split_row_num,real_split_rate),
        case when split_row_num = 1 then real_split_rate end as real_split_rate,
        --決算短信発表後、分割日以降次の決算短信までの、発行済み株式数への分割率適用用のベース分割率、決算短信発表日が分割実施日だった場合、分割後の株式数が記載されるためjoin_start_date != real_split_dateとする
        case when split_row_num = 1 and join_start_date != real_split_date then real_split_rate end as stock_mount_adjust_split_rate,
    from
        split_add
),
data_tb as(--created_at,stock_codeに対し一意
    select
        * except(quarter),--quarterは決算短信由来のずれたquarterなのでここで破棄
        EXP(SUM(LOG(IFNULL(real_split_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY created_at desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS cum_split_rate, --利回りを調整後利回りにするための累積値
        EXP(SUM(LOG(IFNULL(stock_mount_adjust_split_rate,1))) OVER (
            PARTITION BY stock_code,join_start_date
            ORDER BY created_at 
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS final_stock_mount_adjust_split_rate, ----決算短信発表後、分割日以降次の決算短信までの、発行済み株式数への分割率適用用の分割率
    from
        quartely_report_add
),
base_aggre as(--各テクニカル指標の元となる値を集計
    select * ,
        lag(close,1) over(partition by stock_code order by created_at) as before_close, --前日の値
        ifnull(lead(cum_split_rate) over(partition by stock_code order by created_at),1) as adjust_split_rate,--cum_split_rateのままだと当日に累計除算されてしまうのでlagらせる
     from 
        data_tb 
),
cum_split_rate_refine as(--株式分割による調整はここで確定
    select
        * except(stock_amount),
        close * adjust_split_rate as before_adjust_close, --株式分割による調整済みの値がcloseのため、調整前のcloseを再現する　※分割日は累計除算されず、分割日の前日以前は累計除算される        
        final_stock_mount_adjust_split_rate * stock_amount as stock_amount, --分割日に累計除算された株式数     
    from
        base_aggre 
),
trend_add as(--移動平均のクロスを判別するフラグや各指標の元となる値を引き続き集計
    select * ,
        before_adjust_close * stock_amount as market_cap,--時価総額 
    from 
        cum_split_rate_refine
),
trend_lag_add as(--クロス発生か否かを判別するため、前日のフラグ付与,rsiはここで完成
    select 
        *,  
    from
        trend_add
),
sign_add as(--前日のフラグと異なるなら売買サイン,stcasticksも移動平均と同様クロス判別が必要なのでここでフラグ建て
    select *,
        case 
            when market_cap >= 500000000000 then 'large'
            when market_cap >= 200000000000 then 'mid'
            else 'small'
        end as market_cap_section,--時価総額
    from  
        trend_lag_add
),
sign_add2 as(
    select 
        *,
    from 
        sign_add
),
stock_data_mst as(
    select
        distinct
        code,
        type1
    from
        stock_data_mst.stock_data_mst_tokyo_01 
)
select 
    t1.created_at,
    t1.stock_code,
    t1.close,--当日の終値
    t1.before_close,--前日の終値
    t1.market_cap,--時価総額
    t1.market_cap_section,--時価総額帯別セグメント,small,mid,large
    t2.type1,--業種
from 
    sign_add2 as t1
left join
    stock_data_mst as t2
    on t1.stock_code = t2.code        
)


