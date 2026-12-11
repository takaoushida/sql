create or replace table finance_data.topix 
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
        `securities_report.quartely_report_for_learning` 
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
        created_at
    from
        tokyo_01
),
pre_split_tb as(--split_dateが土曜日であることがあるのでsplit_date以降で結合
    select
        t1.* except(split_date),
        t2.created_at,
        row_number() over(partition by stock_code,split_date order by created_at) as split_row_num
    from
        `jpx.stock_split_*` as t1
    inner join
        date_tb as t2
        on t1.split_date <= t2.created_at
),
split_tb as(--split_date以降の最初の日=翌営業日のみにする
    select
        *,
        created_at as split_date
    from
        pre_split_tb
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
        (t3.split_stock_amount + t3.exist_stock_amount) / t3.exist_stock_amount as split_rate,--分割率,カテゴリとしては発表日ベース
        t3.release_date as split_release_date,--株式分割発表日
        (t6.split_stock_amount + t6.exist_stock_amount) / t6.exist_stock_amount as real_split_rate,--実際の分割日ベースの分割率 split_stock_amount:今回の分割で増加する株式数
        row_number() over(partition by t1.stock_code,t6.split_date order by t1.stock_code) as split_row_num,
        t6.split_date as real_split_date
    from
        tokyo_01 as t1
    left join
        quarter_lag_add as t2
        on t1.stock_code = t2.stock_code and t1.created_at between t2.join_start_date and t2.join_end_date 
    left join
        split_tb as t3
        on t1.stock_code = t3.stock_code and t1.created_at = t3.release_date
    left join
        split_tb as t6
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
        *,
        max(split_release_date) over(partition by stock_code order by created_at) as running_release_date,   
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
    select t1.* except(split_rate),
        lag(t1.close,1) over(partition by t1.stock_code order by t1.created_at) as before_close, --前日の値
        t2.split_rate,
        ifnull(lead(t1.cum_split_rate) over(partition by t1.stock_code order by t1.created_at),1) as adjust_split_rate,--調整前株価に戻すためのrate
        case 
            when t1.report_num = 1 then
            last_value(t1.real_split_rate ignore nulls) over(partition by t1.stock_code,t1.quarter,t1.join_start_date order by t1.created_at) 
        end as last_split_rate,--直近の株式分割率        
    from 
        data_tb as t1
    left join
        data_tb as t2
        on t1.stock_code = t2.stock_code and t1.running_release_date = t2.split_release_date
),
cum_split_rate_refine as(
    select
        * except(stock_amount),
        close * adjust_split_rate as before_adjust_close, --調整前株価の再現、時価総額に使用
        final_stock_mount_adjust_split_rate * stock_amount as stock_amount --分割実施~分割を織り込んだ決算短信が発表されるまで株式数を分割後にしたもの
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
        dense_rank() over(order by type1) as type1
    from
        stock_data_mst.stock_data_mst_tokyo_01 
),
sign_add3 as(
    select 
        t1.*,
        t2.type1,
    from 
        sign_add2 as t1
    left join
        stock_data_mst as t2
        on t1.stock_code = t2.code        
),
topix_base as(
    select
        *,
        (close - before_close) / nullif(before_close,0) as topix_return,--topix用の値動きの割合
        market_cap / nullif(sum(market_cap) over(partition by created_at,market_cap_section),0) as market_cap_rate, --topixを作る際の時価総額帯別加重 
    from
        sign_add3        
),
daily_aggre as(
    select
        created_at,
        avg(close / nullif(before_close,0) -1) as daily_return,
    from
        topix_base
    group by 1
),
pre_market as(
    select
        *,
    from
        daily_aggre
),
market as(
    select
        *,
    from
        pre_market
),
--時価総額帯別テクニカル指標用のサブクエリ
market_cap_section_daily as(
    select
        created_at,
        market_cap_section,
        avg(close / nullif(before_close,0) -1) as daily_return,
        sum(topix_return * market_cap_rate) as topix_moving_rate, --値動きの割合に加重をかけて合計する
      from
        topix_base
    group by 1,2
),
topix_rate_add as(
    select
        *,
        EXP(
            SUM(LOG(1 + IFNULL(topix_moving_rate,0))) 
            OVER (
                partition by market_cap_section
                ORDER BY created_at 
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ) AS topix_rate --累積にする
    from
        market_cap_section_daily
)
select
    * ,
    100 * topix_rate as topix --時価総額帯別のtopix
from
    topix_rate_add
)