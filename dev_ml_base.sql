/*
2025-07-31変更点
month,q4_month_diff追加
一筆書きに戻した

*/
DECLARE stock_code STRING;
DECLARE suffix STRING;
--上場廃止銘柄のテーブルがワイルドカードだとメモリオーバーになるので1枚のテーブルにする
for tables in(
    with
    delisting_dataset as(
        select
            distinct
            replace(table_id,'delisting_','') as stock_code
        from    
            stock_data_delisting.__TABLES__
    ),
    delisting_table as(
        select
            distinct 
            stock_code
        from
            stock_data.delisting_tables
    )
    select
        t1.stock_code
    from
        delisting_dataset as t1
    left join
        delisting_table as t2
        on t1.stock_code = t2.stock_code
    where
        t2.stock_code is null and t1.stock_code != 'None'
    order by 1
)
    do  
        execute immediate format(
            """
            insert into stock_data.delisting_tables --日によってフィールドの並び順が違うのでハードコーディング
                select
                    Date,	
                    Open,	
                    High,	
                    Low	,
                    Close,	
                    cast(Volume as int64) as volume,	
                    stock_code
                from
                    `stock_data_delisting.delisting_%s`

            """, 
        tables.stock_code
        );
end for;
##################################################################################################################################################################################################################
create or replace table feature_learning_dev.ml_base
partition by created_at 
cluster by stock_code as(
with
delisting_tb as(
    select
        * except(date),
        cast(date as date) as created_at,
    from
        stock_data.delisting_tables
),
delisting_stock_code as(
    select
        distinct
        stock_code
    from
        delisting_tb
),
delisting_mst as(
    select
        stock_code
    from
        `stock_data_mst.delisting_20*`
    where
        end_date <= current_date('Asia/Tokyo')
),
tokyo_01 as(
    select
        t1.* except(date),
        cast(date as date) as created_at,
    from
        stock_data.tokyo_01 as t1
    left join
        delisting_mst as t2
        on t1.stock_code = t2.stock_code
    left join
        delisting_stock_code as t3
        on t1.stock_code = t3.stock_code
    where
        t2.stock_code is null and t3.stock_code is null
),
all_stock_data as(
    select * from tokyo_01 union all
    select * from delisting_tb
),
base as(
    select
        * ,
        lead(open,1) over(partition by stock_code order by created_at) as contract_price,--翌日の始値が約定価格
    from
        all_stock_data 
),
up_tb as(
    select
        t1.created_at,
        t1.stock_code,
        min(case when t2.high / t1.contract_price >= 1.1 then t2.created_at end) as up_date,
    from
        base as t1
    left join
        base as t2
        on t1.stock_code = t2.stock_code and t1.created_at between date_add(t2.created_at,interval -120 day) and date_add(t2.created_at,interval -1 day)
    group by 1,2
),
down_tb as(
    select
        t1.created_at,
        t1.stock_code,
        min(case when t2.low / t1.contract_price <= 0.9 then t2.created_at end) as down_date,
    from
        base as t1
    left join
        base as t2
        on t1.stock_code = t2.stock_code and t1.created_at between date_add(t2.created_at,interval -120 day) and date_add(t2.created_at,interval -1 day)
    group by 1,2
),
pre_flg as(
    select
        t1.*,
        up_date,
        down_date,
    from
        base as t1
    left join
        up_tb as t2
        on t1.stock_code = t2.stock_code and t1.created_at = t2.created_at
    left join
        down_tb as t3
        on t1.stock_code = t3.stock_code and t1.created_at = t3.created_at
),
flg_add as(
    select
        * except(up_date,down_date),
        case when up_date is not null then 1 end as up_flg,--モデル学習用のフラグ
        date_diff(up_date,created_at,day) as up_past_day,
        case when down_date is not null then 1 end as down_flg,
        date_diff(down_date,created_at,day) as down_past_day,
        case when up_date < ifnull(down_date,current_date('Asia/Tokyo')) then 1 end as win_flg,--bi上のフラグ
        case when down_date < ifnull(up_date,current_date('Asia/Tokyo')) then 1 end as lose_flg, --2026-03-11修正
    from
        pre_flg
),
quartely_report as(
    select
        t1.* ,
        min(t1.period) over(partition by t1.stock_code) as min_period,        
        t1.net_assets / nullif(t1.total_assets,0) as equity_ratio,
        t2.year3_red_count,
        ifnull(t1.q1_reward,0) + ifnull(t1.q2_reward,0) + ifnull(t1.q3_reward,0) + ifnull(t1.q4_reward,0) as stock_reward
    from
        `securities_report_dev.quartely_report_for_learning` as t1
    left join
        `securities_report_dev.quartely_report_for_bi` as t2
        on t1.stock_code = t2.stock_code and t1.period = t2.period and t1.quarter = t2.quarter
),
quartely_report_row_add as(--訂正を含めて最終行を割り出す,stock_code,period,quarter,release_date,refine_flgに対して一意
    select
        * ,
        case when q1_reward > 0 then 1 else 0 end as q1_flg,
        case when q2_reward > 0 then 1 else 0 end as q2_flg,
        case when q3_reward > 0 then 1 else 0 end as q3_flg,
        case when q4_reward > 0 then 1 else 0 end as q4_flg,      
        row_number() over(partition by stock_code,period,quarter order by release_date desc,refine_flg desc) as row_number
    from
        quartely_report
),
quartely_report_max_only as(--最終行のみにする 
    select
        *,
        q1_flg + q2_flg + q3_flg + q4_flg as reward_cnt
    from
        quartely_report_row_add
    where
        row_number = 1
),
quartely_report_lag_add as(--前年同期比のために前年同期を付与
    select
        *,
        lag(earnings) over(partition by stock_code order by release_date) as last_earnings,
        lag(operating_income) over(partition by stock_code order by release_date) as last_operating_income,
        lag(ordinaly_profit) over(partition by stock_code order by release_date) as last_ordinaly_profit,
        lag(net_income) over(partition by stock_code order by release_date) as last_net_income --1Q前の純利益
    from
        quartely_report_max_only
),
quarter4 as(--4期のみにする,irbankをここに加えるつもりだったが証券コードは5年経過すると再利用されるようなので断念
    select
        *,
    from
        quartely_report_lag_add
    where
        quarter = 4
),
irbank as(
    select
        *,
        cast(format_date('%Y',year) as int64) as period
    from
        securities_report.irbank_past_data
),
quarter4_union as(
    select
        coalesce(t1.stock_code,t2.stock_code) as stock_code,
        coalesce(t1.period,t2.period) as period,
        coalesce(t1.earnings,t2.earnings /1000000) as earnings,
        coalesce(t1.operating_income,t2.operating_income /1000000) as operating_income,        
        coalesce(t1.net_income,t2.net_income /1000000) as net_income,
        t1.stock_reward,
    from
        quarter4 as t1
    full outer join
        irbank as t2
        on t1.stock_code = t2.stock_code and t1.period = t2.period
),
quarter4_union_lead_add as(
    select
        *,
        lead(period,1) over(partition by stock_code order by period) as next_period,
    from
        quarter4_union
),
quarter_union_flg_add as(--年度が飛んでいる行にフラグ立て
    select
        *,
        case when next_period != period +1 then 1 end as skip_flg,
    from
        quarter4_union_lead_add
),
quarter4_union_runnings as(
    select
        *,
        sum(skip_flg) over(partition by stock_code order by period desc) as other_code_flg --年が飛んでいる=別銘柄
    from
        quarter_union_flg_add
),
crease_add as(--減益となった場合フラグを立てる
    select
        *,        
        case 
            when earnings / nullif(lag(earnings,1) over(partition by stock_code order by period),0) < 0.95 then 1 
        end as earnings_flg, --売上が前年比95％未満ならフラグ
        case
            when operating_income / nullif(earnings,0) < 0.05 then 1 
        end as operating_income_flg, --営業利益率が5%未満ならフラグ
        case
            when net_income - lag(net_income,1) over(partition by stock_code order by period) < 0 then 1
        end as decrease_flg,
        case
            when net_income - lag(net_income,1) over(partition by stock_code order by period) > 0 then 1
        end as increase_flg,        
    from
        quarter4_union_runnings
    where
        other_code_flg is null --2025-11-13 抜けてたので追加
),
crease_running as(--減益となった累計回数を付与
    select
        *,
        sum(earnings_flg) over(partition by stock_code order by period) as running_earnings_flg,
        sum(operating_income_flg) over(partition by stock_code order by period) as running_operating_income_flg,
        sum(increase_flg) over(partition by stock_code order by period) as running_increase,
        sum(decrease_flg) over(partition by stock_code order by period) as running_decrease
    from
        crease_add
),
crease_num_add as(--累計減益回数毎の累計行数=連続増益回数を集計
    select
        *,
        count(period) over(partition by stock_code,running_earnings_flg order by period) -1 as earnings_num,--売上維持連続期数,increase_numと違いcountなので-1する必要がある
        count(period) over(partition by stock_code,running_operating_income_flg order by period) -1 as operating_income_num,--営業利益率維持連続期数
        sum(increase_flg) over(partition by stock_code,running_decrease order by period) as increase_num,--partition by が逆にしてある点に注意
        sum(decrease_flg) over(partition by stock_code,running_increase order by period) * -1 as decrease_num,--逆にすることで累計が成立する
        max(period) over(partition by stock_code) as max_period
    from
        crease_running
),
crease_num_fin as(
    select
        * except(increase_num,decrease_num),
        coalesce(increase_num,decrease_num) as increase_num
    from
        crease_num_add
),
max_period_only as(--最新の4期のみにする
    select
        *
    from
        crease_num_fin
    where
        period = max_period
),
quartely_report_join_tb as(--最新の期が4期でない場合nullとなってしまうのでその場合最新の4期の連続増益回数を付与,stock_code,period,quarterに対し一意
    select
        t1.* except(min_period,refine_flg),
        case
            when t1.period = t1.min_period and t2.earnings_num is null then null
            else coalesce(t2.earnings_num,t3.earnings_num) 
        end as earnings_num, --4Qを迎えていないperiodに最後の4Qの値を付与
        case
            when t1.period = t1.min_period and t2.operating_income_num is null then null
            else coalesce(t2.operating_income_num,t3.operating_income_num) 
        end as operating_income_num,
        case
            when t1.period = t1.min_period and t2.increase_num is null then null
            else coalesce(t2.increase_num,t3.increase_num) 
        end as increase_num,
        case when t2.stock_code is null then 1 end as period_null_flg, --4Qを迎えていないperiodにフラグが立つ
        --quarter単体の売上～純利益
        case 
            when t1.quarter = 1 then t1.earnings  
            else t1.earnings - t1.last_earnings
        end as quarter_earnings,
        case 
            when t1.quarter = 1 then t1.operating_income  
            else t1.operating_income - t1.last_operating_income 
        end as quarter_operating_income,
        case 
            when t1.quarter = 1 then t1.ordinaly_profit  
            else t1.ordinaly_profit - t1.last_ordinaly_profit 
        end as quarter_ordinaly_profit,
        case 
            when t1.quarter = 1 then t1.net_income  --1Qはnet_incomeそのものがquarter_net_income
            else t1.net_income - t1.last_net_income --それ以外は直前のnet_incomeとの差分がquarter_net_income
        end as quarter_net_income,        
    from
        quartely_report_lag_add as t1
    left join
        crease_num_fin as t2
        on t1.stock_code = t2.stock_code and t1.period = t2.period
    left join
        max_period_only as t3
        on t1.stock_code = t3.stock_code
),
quarter_lag_add as(
    select
        * except(earnings_num,operating_income_num,increase_num,period_null_flg,last_earnings,last_operating_income,last_ordinaly_profit,last_net_income),
        case 
            when period_null_flg is null then earnings_num
            when earnings / nullif(before_earnings,0) >= 0.95 then earnings_num +1 
            else 0
        end as earnings_num,--直近で4Qを迎えていない場合、直近の値で各数値を増減させる
        case 
            when period_null_flg is null then operating_income_num
            when operating_income / nullif(earnings,0) >= 0.05  then operating_income_num +1 
            else 0
        end as operating_income_num,        
        case 
            when period_null_flg is null then increase_num --4Qを迎えているならそのまま
            --4Qを迎えていない場合
            when increase_num > 0 and net_income - before_net_income >= 0 then increase_num +1 --before_net_incomeは前年同期の純利益,増益中なら前年同期比でプラスならinrease_numが増加
            when increase_num < 0 and net_income - before_net_income < 0 then increase_num -1  --減益中ならマイナスならincrease_numがさらに減る
            when net_income - before_net_income >= 0 then 1 --上2行の逆ケース,増益中で減益になったらとその逆,新たに1 or -1から始まる
            when net_income - before_net_income < 0 then -1
        end as increase_num, --4Qを迎えていない場合最後のincrease_numに値を足す(マイナスなら引く)
        sum(quarter_net_income) over(partition by stock_code order by period,quarter rows between 3 preceding and current row) as running_net_income, --年度で閉じない1年間の純利益,roe,roaの分母
        count(release_date) over(partition by stock_code order by release_date desc) as report_num,
        lag(quarter_earnings) over(partition by stock_code order by period,quarter) as last_quarter_earnings,
        lag(quarter_operating_income) over(partition by stock_code order by period,quarter) as last_quarter_operating_income,
        lag(quarter_ordinaly_profit) over(partition by stock_code order by period,quarter) as last_quarter_ordinaly_profit,
        lag(quarter_net_income) over(partition by stock_code order by period,quarter) as last_quarter_net_income,
        sum(quarter_net_income) over(partition by stock_code order by period,quarter rows between 3 preceding and current row) * 1000000 as total_net_income --直近4Qの純利益合計
    from
        quartely_report_join_tb
),
increase_num_add as(
    select
        * except(quarter_earnings,quarter_operating_income,quarter_ordinaly_profit,
                 before_earnings,before_operating_income,before_ordinaly_profit,   last_quarter_earnings,last_quarter_operating_income,last_quarter_ordinaly_profit,last_quarter_net_income
        ),
        --前quarter非の経営指標増減率
        (earnings - last_quarter_earnings) / nullif(abs(last_quarter_earnings),0) as quarter_earnings_rate,
        (operating_income - last_quarter_operating_income) / nullif(abs(last_quarter_operating_income),0) as quarter_operating_income_rate,
        (ordinaly_profit - last_quarter_ordinaly_profit) / nullif(abs(last_quarter_ordinaly_profit),0) as quarter_ordinaly_profit_rate,
        (net_income - last_quarter_net_income) / nullif(abs(last_quarter_net_income),0) as quarter_net_income_rate,--純利益(前quarter比)
        --前年同期比の経営指標増減率
        (earnings - before_earnings) / nullif(abs(before_earnings),0) as earnings_rate,
        (operating_income - before_operating_income) / nullif(abs(before_operating_income),0) as operating_income_rate,
        (ordinaly_profit - before_ordinaly_profit) / nullif(abs(before_ordinaly_profit),0) as ordinaly_profit_rate,
        (net_income - before_net_income) / nullif(abs(before_net_income),0) as net_income_rate,--純利益(前年同期比)
    from
        quarter_lag_add
),
pre_supervision as(--管理銘柄のテーブル
    select
        * except(url,excluded,name),
        ifnull(date_add(lead(release_date,1) over(partition by stock_code order by release_date),interval -1 day),current_date('Asia/Tokyo')) as end_date
    from    
        `stock_data.supervision_*`
),
supervision as(
    select
        * ,
        case
            when status = '指定' then reason
        end as supervision_reason
    from
        pre_supervision
),
buyback_join as(--期間がかぶることがある
    select
        t1.*,        
        case 
            when date_diff(t1.created_at,t2.start_date,day) between -20 and 0 then 1
        end as buyback_flg
    from
        flg_add  as t1
    left join
        `jpx.buyback_*` as t2
        on t1.stock_code = t2.stock_code and t1.created_at between t2.release_date and t2.end_date
),
buyback_unique as(
    select
        created_at,
        stock_code,
        case when sum(buyback_flg) > 0 then 1 end as buyback_flg
    from
        buyback_join
    group by 1,2
),
date_tb as(
    select
        distinct
        created_at,
        min(created_at) over() as min_dt
    from
        flg_add
),
pre_split_tb as(--split_dateが土曜日であることがあるのでsplit_date以降で結合,決算短信のrelease_dateでの株式分割発表も将来的に入れるか検討余地あり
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
        split_stock_amount / exist_stock_amount + 1 as split_rate,
        created_at as split_date
    from
        pre_split_tb
    where
        split_row_num = 1
),
pre_confirm_split_tb as(
    select
        t1.* except(split_date),
        t2.created_at,
        row_number() over(partition by stock_code,split_date order by created_at) as split_row_num
    from
        securities_report_dev.split_list as t1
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
nikkei_vi_tb as(
    select
        *,
        close as nikkei_vi,
        lag(close,1) over(order by date) as last_vi
    from
        finance_data.nikkei_vi
),
nikkei_vi_rate_add as(
    select
        *,
        (close - last_vi) / last_vi as vi_change_rate
    from
        nikkei_vi_tb
),
###########################################################################################################################################################################################################################
#########################################################################株価データに経営指標を結合##########################################################################################################################
###########################################################################################################################################################################################################################
split_add as(
    select
        t1.*,
        date_diff(t1.created_at,t2.release_date,day) as report_release_past_day,
        case when quarter = 4 then t2.release_date end as q4_release_date,
        t2.* except(stock_code),    
        extract(month from t1.created_at) as month,    
        case when period_month + 1 = 13 then 1 else period_month + 1 end as period_start_month,
        t3. split_rate,--分割率,カテゴリとしては発表日ベース
        t3.release_date as split_release_date,--株式分割発表日
        t6.split_rate as real_split_rate,--実際の分割日ベースの分割率 split_stock_amount:今回の分割で増加する株式数
        t4.buyback_flg,
        t5.supervision_reason,
        t5.release_date as supervision_release_date,
        row_number() over(partition by t1.stock_code,t6.split_date order by t1.stock_code) as split_row_num,
        t6.split_date as real_split_date,
        t7.nikkei_vi,
        t7.vi_change_rate --恐怖指数前日比
    from
        flg_add as t1
    left join
        increase_num_add as t2
        on t1.stock_code = t2.stock_code and t1.created_at between t2.join_start_date and t2.join_end_date 
    left join
        split_tb as t3
        on t1.stock_code = t3.stock_code and t1.created_at = t3.release_date
    left join
        buyback_unique as t4
        on t1.stock_code = t4.stock_code and t1.created_at = t4.created_at
    left join supervision as t5
        on t1.stock_code = t5.stock_code and t1.created_at between t5.release_date and t5.end_date
    left join
        confirm_split_tb as t6 --stock_split,決算短信,mufgで取得したすべての株式分割日とrate
        on t1.stock_code = t6.stock_code and t1.created_at = t6.split_date
    left join
        nikkei_vi_rate_add as t7
    on t1.created_at = t7.date
),
quartely_report_add as(--実際の分割日ベースの分割率を翌営業日のみにする,split_row_num=1以外には付与されないがjoinで行が増幅するのでdistinct
    select
        distinct
        * except(split_row_num,real_split_rate),
        case when split_row_num = 1 then real_split_rate end as real_split_rate,
        --決算短信発表後、分割日以降次の決算短信までの、発行済み株式数への分割率適用用のベース分割率、決算短信発表日が分割実施日だった場合、分割後の株式数が記載されるためjoin_start_date != real_split_dateとする
        case when split_row_num = 1 and join_start_date != real_split_date then real_split_rate end as stock_mount_adjust_split_rate,
        last_value(q4_release_date ignore nulls) over(partition by stock_code order by created_at) as last_q4_release_date,  --最後に出た4qの決算短信の公開日
        case when month - period_start_month < 0 then month - period_start_month + 12 else month - period_start_month end + 1 as month_diff, --日付ベースの決算月からの月数
    from
        split_add
),
data_tb as(--created_at,stock_codeに対し一意
    select
        * except(quarter),--quarterは決算短信由来のずれたquarterなのでここで破棄
        close / nullif(((running_net_income*1000000)/nullif(stock_amount,0)),0) as per,--株価収益率
        close / nullif(((net_assets*1000000)/nullif(stock_amount,0)),0) as pbr,--株価純資産倍率　※2024年版ではnet_assets*1000000*4になっていた,net_assetsは純資産だから四半期ごとの値じゃないので4倍してはいけない
        (running_net_income*1000000) / ((total_assets*1000000) * nullif((equity_ratio),0))  as roe,--自己資本利益率
        (running_net_income*1000000) / nullif((total_assets*1000000),0) as roa,--総資産利益率           
        max(split_release_date) over(partition by stock_code order by created_at) as running_release_date,   
        date_diff(created_at,supervision_release_date,day) as supervision_past_day,
        avg(volume) over(partition by stock_code order by created_at rows between 250 preceding and current row) as avg_volume_1y,  --年間出来高平均
        case
            when month_diff in(1,2,3) then 1
            when month_diff in(4,5,6) then 2
            when month_diff in(7,8,9) then 3
            when month_diff in(10,11,12) then 4
            when month_diff >= 13 then 5
        end as quarter,--日付ベースの決算月からのQ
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
        avg(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 5 preceding and current row) as close_avg1, --5日間平均 
        avg(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 20 preceding and current row) as close_avg2, --20日間平均
        avg(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 60 preceding and current row) as close_avg3, --60日間平均
        stddev(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 20 preceding and current row) as stddev2,
        lag(t1.close,1) over(partition by t1.stock_code order by t1.created_at) as before_close, --前日の値
        lag(t1.close,2) over(partition by t1.stock_code order by t1.created_at) as before_day3_close, 
        lag(t1.close,3) over(partition by t1.stock_code order by t1.created_at) as before_day4_close, 
        lag(t1.close,4) over(partition by t1.stock_code order by t1.created_at) as before_day5_close, 
        lag(t1.close,5) over(partition by t1.stock_code order by t1.created_at) as before_day6_close, 
        lag(t1.close,6) over(partition by t1.stock_code order by t1.created_at) as before_day7_close, --7日前の値
        lag(t1.close,20) over(partition by t1.stock_code order by t1.created_at) as before_day20_close,
        lag(t1.close,20) over(partition by t1.stock_code order by t1.created_at) as before_day60_close,
        min(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 6 preceding and current row) as range_min,--直近7日間の最安値,
        max(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 6 preceding and current row) as range_max,--直近7日間の最高値,
        min(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 13 preceding and current row) as range_min2,--直近7日間の最安値,
        max(t1.close) over(partition by t1.stock_code order by t1.created_at rows between 13 preceding and current row) as range_max2,--直近7日間の最高値,
        t2.split_rate,
        ifnull(lead(t1.cum_split_rate) over(partition by t1.stock_code order by t1.created_at),1) as adjust_split_rate,--cum_split_rateのままだと当日に累計除算されてしまうのでlagらせる
        case 
            when t1.report_num = 1 then
            last_value(t1.real_split_rate ignore nulls) over(partition by t1.stock_code,t1.quarter,t1.join_start_date order by t1.created_at) 
        end as last_split_rate,--直近の株式分割率        
        t1.avg_volume_1y / t1.stock_amount as free_float_ratio, --流動株比率
        case
            when t1.reward_cnt in (2) and t1.quarter in(2,4) then 1
            when t1.reward_cnt = 1 and t1.quarter = 4 then 1
        end as reward_quarter,--配当が出た後Q
        case
            when t1.reward_cnt = 2 and t1.quarter in(1,3) then 1
            when t1.reward_cnt = 1 and t1.quarter = 1 then 1
        end as after_reward_quarter,--配当が出るQ

     from 
        data_tb as t1
    left join
        data_tb as t2
        on t1.stock_code = t2.stock_code and t1.running_release_date = t2.split_release_date
),
cum_split_rate_refine as(--株式分割による調整はここで確定
    select
        * except(stock_reward,stock_amount,final_stock_mount_adjust_split_rate,adjust_split_rate),
        stock_reward / final_stock_mount_adjust_split_rate as stock_reward, --分割日に累計除算された配当
        close * adjust_split_rate as before_adjust_close, --株式分割による調整済みの値がcloseのため、調整前のcloseを再現する　※分割日は累計除算されず、分割日の前日以前は累計除算される        
        final_stock_mount_adjust_split_rate * stock_amount as stock_amount, --分割日に累計除算された株式数
        case when reward_quarter is not null then max(month_diff) over(partition by stock_code,period,quarter) end as pre_reward_month_diff,
        case when after_reward_quarter is not null then  min(month_diff) over(partition by stock_code,period,quarter) end as pre_after_reward_month_diff,
        row_number() over(partition by stock_code,period,month order by created_at desc) as desc_day_of_month         
    from
        base_aggre 
),
trend_add as(--移動平均のクロスを判別するフラグや各指標の元となる値を引き続き集計
    select * except(split_release_date,running_release_date),
        case when close_avg1 >= close_avg2 then 'upper' else 'lower' end as trend1,--5日間平均が20日平均を上回っていればupper
        case when close_avg2 >= close_avg3 then 'upper' else 'lower' end as trend2,
        case when close > before_close then close - before_close else 0 end as gain,
        case when close < before_close then before_close - close else 0 end as loss,
        close_avg2 + stddev2 as bolinger_up1,
        close_avg2 + (2*stddev2) as bolinger_up2,
        close_avg2 + (3*stddev2) as bolinger_up3, 
        close_avg2 - stddev2 as bolinger_low1,
        close_avg2 - (2*stddev2) as bolinger_low2,
        close_avg2 - (3*stddev2) as bolinger_low3,         
        min(close) over(partition by stock_code order by created_at rows between 60 preceding and current row) as min_60day_close,--直近N日の最安値
        max(close) over(partition by stock_code order by created_at rows between 60 preceding and current row) as max_60day_close,--直近N日の最安値
        min(close) over(partition by stock_code order by created_at rows between 750 preceding and current row) as min_3year_close,--直近N日の最安値
        max(close) over(partition by stock_code order by created_at rows between 750 preceding and current row) as max_3year_close,--直近N日の最安値
        min(created_at) over(partition by stock_code) min_dt,
        (close - range_min) / nullif((range_max - range_min),0) as k_value,
        (close - range_min2) / nullif((range_max2 - range_min2),0) as k_value2,
        ((close - ifnull(before_day7_close,0)) / nullif(before_day7_close,0)) * 100 as roc,
        case when close > before_close then 1 else 0 end as day2_cnt,
        case when close > before_day3_close then 1 else 0 end as day3_cnt,
        case when close > before_day4_close then 1 else 0 end as day4_cnt,
        case when close > before_day5_close then 1 else 0 end as day5_cnt,
        case when close > before_day6_close then 1 else 0 end as day6_cnt,
        case when close > before_day7_close then 1 else 0 end as day7_cnt,
        case
            when close > before_close then 'up'
            when close < before_close then 'down'
            else 'stay'
        end as price_movement,
        date_diff(created_at,running_release_date,day) as release_past_day,
        (close - before_close) / before_close as daily_volatility, --分母は以前はcloseだった
        lag(stock_reward,1) over(partition by stock_code order by created_at) as before_stock_reward,
        before_adjust_close * stock_amount as market_cap,--時価総額 
        case 
            when reward_quarter is not null and month_diff = pre_reward_month_diff and desc_day_of_month in(1,2) then 1
            when reward_quarter is not null and month_diff = pre_reward_month_diff then -1
            when reward_quarter is not null and month_diff - pre_reward_month_diff = -1 then -2
            when after_reward_quarter is not null and month_diff = pre_after_reward_month_diff then 1
            when after_reward_quarter is not null and month_diff - pre_after_reward_month_diff = 1 then 2
        end as ex_dividend_flg --配当落ち,配当が確定する前月:-2,当月:-1,翌月:1,翌々月:2
    from 
        cum_split_rate_refine
),
trend_lag_add as(--クロス発生か否かを判別するため、前日のフラグ付与,rsiはここで完成
    select 
        *,
        lag(trend1,1) over(partition by stock_code order by created_at) as before_trend1,
        lag(trend2,1) over(partition by stock_code order by created_at) as before_trend2,
        avg(gain) over (partition by stock_code order by created_at rows between 13 preceding and current row) as avg_gain,
        avg(loss) over (partition by stock_code order by created_at rows between 13 preceding and current row) as avg_loss,
        avg(k_value) over(partition by stock_code order by created_at rows between 2 preceding and current row) as d_value,
        avg(k_value2) over(partition by stock_code order by created_at rows between 2 preceding and current row) as d_value2,
        count(case when close - before_close > 0 then close end) over(partition by stock_code order by created_at rows between 11 preceding and current row) as upper_days,
        day2_cnt + day3_cnt + day4_cnt + day5_cnt + day6_cnt + day7_cnt +1 as close_rank,
        ifnull(sum(case when price_movement = 'up' then volume else 0 end) over(partition by stock_code order by created_at rows between 19 preceding and current row),0) as up_volume,
        ifnull(sum(case when price_movement = 'down' then volume else 0 end) over(partition by stock_code order by created_at rows between 19 preceding and current row),0) as down_volume,
        ifnull(sum(case when price_movement = 'stay' then volume else 0 end) over(partition by stock_code order by created_at rows between 19 preceding and current row),0) as stay_volume,
        case 
            when release_past_day <= 30 then
                case
                    when split_rate < 2 then 1
                    when split_rate < 5 then 2
                    when split_rate >= 5 then 3
            end 
        end as stock_split,
        case
            when stock_reward / nullif(before_stock_reward,0) > 1 then 1
        end as stock_reward_increase_flg,
        case   
            when close >= bolinger_up3 then 3
            when close >= bolinger_up2 then 2
            when close >= bolinger_up1 then 1
            when close <= bolinger_low3 then -3
            when close <= bolinger_low2 then -2
            when close <= bolinger_low1 then -1
            else 0
        end as bolinger
    from
        trend_add
),
sign_add as(--前日のフラグと異なるなら売買サイン,stcasticksも移動平均と同様クロス判別が必要なのでここでフラグ建て
    select * except(stock_reward_increase_flg),
        case when trend1 = 'upper' and before_trend1 = 'lower' then 1
             when trend1 = 'lower' and before_trend1 = 'upper' then 4
             when trend1 = 'upper' then 2
             when trend1 = 'lower' then 3
        end as moving_avg,
        case when trend2 = 'upper' and before_trend2 = 'lower' then 1
             when trend2 = 'lower' and before_trend2 = 'upper' then 4
             when trend2 = 'upper' then 2
             when trend2 = 'lower' then 3
        end as moving_avg2,
        case when k_value >= d_value then 'upper' else 'lower' end as stocas_trend,
        case when k_value2 >= d_value2 then 'upper' else 'lower' end as stocas_trend2,
        (upper_days / 12) as psychological,
        case
            when avg_loss = 0 then 1
            else 1 - (1 / (1 + (avg_gain / avg_loss)))
        end as rsi,
        lag(close_rank,1) over(partition by stock_code order by created_at) as day1_close_rank,
        lag(close_rank,2) over(partition by stock_code order by created_at) as day2_close_rank,
        lag(close_rank,3) over(partition by stock_code order by created_at) as day3_close_rank,
        lag(close_rank,4) over(partition by stock_code order by created_at) as day4_close_rank,
        lag(close_rank,5) over(partition by stock_code order by created_at) as day5_close_rank,
        lag(close_rank,6) over(partition by stock_code order by created_at) as day6_close_rank,
        ((up_volume + (stay_volume/2)) / nullif((down_volume + (stay_volume/2)),0)) as volume_ratio,
        sum(stock_reward_increase_flg) over(partition by stock_code order by created_at rows between 4 preceding and current row) as stock_reward_increase_flg,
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
        lag(stocas_trend,1) over(partition by stock_code order by created_at) as before_stocas ,
        lag(stocas_trend2,1) over(partition by stock_code order by created_at) as before_stocas2 ,
        ifnull(pow((7- close_rank),2),0) + ifnull(pow((6- day1_close_rank),2),0) + ifnull(pow((5- day2_close_rank),2),0) + ifnull(pow((4- day3_close_rank),2),0) + ifnull(pow((3- day4_close_rank),2),0)
        + ifnull(pow((2- day5_close_rank),2),0) + ifnull(pow((1- day6_close_rank),2),0) as rci_d_value
    from 
        sign_add
),
stock_data_mst_union as(
    select code,type1 from stock_data_mst.stock_data_mst_tokyo_01 union all
    select code,type1 from `stock_data_mst.stock_data_mst_tokyo_delisting_*`
),
stock_data_mst as(
    select
        distinct
        code,
        dense_rank() over(order by type1) as type1
    from
        stock_data_mst_union
),
sign_add3 as(
    select 
        t1.* except(stock_reward_increase_flg),
        case when stocas_trend = 'upper' and before_stocas = 'lower' then 1
             when stocas_trend = 'lower' and before_stocas = 'upper' then 4
             when stocas_trend = 'upper' then 2
             when stocas_trend = 'lower' then 3
        end as stocasticks,
        case when stocas_trend2 = 'upper' and before_stocas2 = 'lower' then 1
             when stocas_trend2 = 'lower' and before_stocas2 = 'upper' then 4
             when stocas_trend2 = 'upper' then 2
             when stocas_trend2 = 'lower' then 3
        end as stocasticks2,
        (1 - ((rci_d_value * 6) / (7*48))) as rci,  --分母はn(nの2乗-1),7日なので7*48
        close / nullif(close_avg1,0) as short_envelope, 
        close / nullif(close_avg2,0) as envelope, --20日移動平均に対する移動平均乖離率(default)
        close / nullif(close_avg3,0) as long_envelope, 
        case
            when date_diff(created_at,min_dt,day) < 60 then null   --N日経過していないならnull
            else close / min_60day_close 
        end as day60_bottom_relative_rate,
        case
            when date_diff(created_at,min_dt,day) < 60 then null   --N日経過していないならnull
            else close / max_60day_close 
        end as day60_top_relative_rate,
        case
            when date_diff(created_at,min_dt,day) < 100 then null   --N日経過していないならnull
            else close / min_3year_close 
        end as bottom_relative_rate,
        case
            when date_diff(created_at,min_dt,day) < 100 then null   --N日経過していないならnull
            else close / max_3year_close 
        end as top_relative_rate,
        t2.type1,
        case when t1.stock_reward_increase_flg is not null then 1 end as stock_reward_increase_flg,
        case 
          when t1.report_release_past_day < 7 then 1
          when t1.report_release_past_day < 14 then 2
          when t1.report_release_past_day < 30 then 3
          when t1.report_release_past_day < 60 then 4
          when t1.report_release_past_day < 95 then 5
          else 6 
        end as past_day_tier --決算短信公開後経過日数,増益の場合30日まではup率が高い,減益の場合2か月以上経過すると高い
    from 
        sign_add2 as t1
    left join
        stock_data_mst as t2
        on t1.stock_code = t2.code        
),
minkabu as (
    select
        *
    from
        stock_data_mst.ipo_date_tb
),
point_add as(
    select
        t1.created_at,
        t1.stock_code,
        t1.quarter as quarter,--ただのQは決算短信由来のQでjoin_start,end_date結合によりずれる
        t1.period_month,
        t1.type1,
        t1.close,
        t1.volume,
        contract_price,--約定値段
        up_flg,
        down_flg,
        win_flg,
        lose_flg,
        round(stock_reward / nullif(before_adjust_close,0),4) as reward_rate, --調整後利回り
        stock_reward,--調整後配当
        --前quarter比の経営指標
        case
            when quarter_earnings_rate < -3 then -3
            when quarter_earnings_rate >= 3 then 3
            else round(quarter_earnings_rate,4)
        end  as quarter_earnings_rate,
        case
            when quarter_operating_income_rate < -3 then -3
            when quarter_operating_income_rate >= 3 then 3
            else round(quarter_operating_income_rate,4)
        end as quarter_operating_income_rate,
        case
            when quarter_ordinaly_profit_rate < -3 then -3
            when quarter_ordinaly_profit_rate >= 3 then 3
            else round(quarter_ordinaly_profit_rate,4)
        end as quarter_ordinaly_profit_rate,
        case
            when quarter_net_income_rate < -3 then -3
            when quarter_net_income_rate >= 3 then 3
            else round(quarter_net_income_rate,4)
        end as quarter_net_income_rate,        
        --前年同期比の経営指標
        case
            when earnings_rate < -3 then -3
            when earnings_rate >= 3 then 3
            else round(earnings_rate,4)
        end as earnings_rate,
        case
            when operating_income_rate < -3 then -3
            when operating_income_rate >= 3 then 3
            else round(operating_income_rate,4)
        end as operating_income_rate,
        case
            when ordinaly_profit_rate < -3 then -3
            when ordinaly_profit_rate >= 3 then 3
            else round(ordinaly_profit_rate,4)
        end as ordinaly_profit_rate,
        case
            when net_income_rate < -3 then -3
            when net_income_rate >= 3 then 3
            else round(net_income_rate,4)
        end as net_income_rate,  
        round(per,4) as per, --株価収益率,株価 ÷ 1株あたり純利益（EPS）,高いほど割高
        round(pbr,4) as pbr,--株価純資産倍率株価 ÷ 1株あたり純資産（BPS）,低いと稼げていない会社,高いと割高
        round(roe,4) as roe,--自己資本利益率
        round(roa,4) as roa,--総資産利益率
        moving_avg,--移動平均
        moving_avg2, --2025-12-02追加
        round(rsi,4) as rsi,--14日間のRSI
        stocasticks,--7日間のストキャスティクス
        stocasticks2,--14日間のストキャスティクス 2025-12-02追加
        round(volume_ratio,4) as volume_ratio,
        round(psychological,4) as psychological,
        round(roc,4) as roc,
        round(rci,4) as rci,
        round(short_envelope,4) as short_envelope, --5日間の移動平均乖離率 2025-12-02追加
        round(envelope,4) as envelope, --20日間の移動平均乖離率
        round(long_envelope,4) as long_envelope, --60日間の移動平均乖離率 2025-12-02追加
        round(bottom_relative_rate,4) as bottom_relative_rate,--直近3年の最安値に対する元終値の割合
        round(top_relative_rate,4) as top_relative_rate,--同上の最高値
        round(day60_bottom_relative_rate,4) as day60_bottom_relative_rate,
        round(day60_top_relative_rate,4) as day60_top_relative_rate,        
        case 
            when date_diff(t1.created_at,t2.ipo_date,year) < 0 then null --ホールディングスになるなどで再上場の場合再上場日を取得している
            when date_diff(t1.created_at,t2.ipo_date,year) <= 3 then date_diff(t1.created_at,t2.ipo_date,year)
        end as ipo_flg, --上場日から直近1年間にフラグ→直近3年間では実年数
        stock_split,--株式分割(カテゴリ),1:1-1未満,2:1-5未満,3:1-5以上
        buyback_flg,--自社株買い(カテゴリ),買いが開始される20日前～当日にフラグが立つ ※多くの場合は前営業日に発表ではある
        supervision_reason,--管理銘柄になっている理由
        supervision_past_day,
        market_cap_section,--時価総額
        case
            when close_avg2 < 50 then 1
            when close_avg2 < 300 then 2
            when close_avg2 < 1000 then 3
            when close_avg2 < 5000 then 4
            else 5
        end as price_range,--価格帯
        round(avg(abs(daily_volatility)) over(partition by t1.stock_code order by created_at  rows between 60 preceding and current row),4) as volatility, --3か月の値動きの荒さ
        round(close / before_close,4) as day2_crease_rate,
        round(close / before_day5_close,4) as day5_crease_rate,--前週比
        round(close / before_day20_close,4) as day20_crease_rate,--前月比
        round(close / before_day60_close,4) as day60_crease_rate,--三か月前比
        (stock_reward * stock_amount) / nullif(total_net_income,0) as payout_ratio, --配当性向,特徴量ではない
        case 
            when increase_num <= -3 then -3
            when increase_num >= 3 then 3
            else increase_num
        end as increase_num,
        case 
            when report_release_past_day >= 120 or net_income is null or before_net_income is null then 1 
        end as irregular_flg,
        change_flg,
        case
            when year3_red_count is null then 0
            when year3_red_count between 0 and 5 then 1
            when year3_red_count between 6 and 11 then 2
            when year3_red_count >= 12 then 3
        end as year3_red_count,--直近3年間の赤字クオーター数　※累積の純利益から算出,四半期ごとに赤字か否かではない
        case 
            when equity_ratio >=0.5 then 2
            when equity_ratio >= 0.3 then 1
            else 0
        end as p1,--自己資本比率による加点
        case
            when roa >= 0.05 then 2
            when roa >= 0.02 then 1
            else 0
        end as p2,--ROA(総資産利益率)による加点
        case
            when roe >= 0.1 then 2
            when roe >= 0.05 then 1
            else 0
        end as p3,--ROE(自己資本利益率)による加点
        case
            when (stock_reward * stock_amount) / nullif(net_income,0) < 0.2 then 1
            when (stock_reward * stock_amount) / nullif(net_income,0) < 0.5 then 2
            when (stock_reward * stock_amount) / nullif(net_income,0) < 0.8 then 1
            else 0
        end as p4,--配当性向による加点
        case
            when operating_income / nullif(earnings,0) >= 0.1 then 2
            when operating_income / nullif(earnings,0) >= 0.05 then 1
            else 0
        end as p5,--営業利益率による加点
        case
            when earnings_num >= 3 then 3
            else ifnull(earnings_num,0)
        end as p6,--連続売上維持期数による加点(最大3)
        case
            when operating_income_num >= 3 then 3
            else ifnull(operating_income_num,0)
        end as p7,--連続営業利益率維持期数による加点(最大3)
        case
            when increase_num >= 3 then 3
            when increase_num < 0 then 0
            else ifnull(increase_num,0)
        end as p8,--連続増益期数による加点(最大3)
        stock_reward_increase_flg, --増配(5日間) 2025-12-02追加
        round((quarter_net_income*1000000 * 4) / market_cap,4) as net_income_annualized_ratio, --純利益÷時価総額
        case when (net_income - before_net_income) / nullif(abs(before_net_income),0) > 0 then past_day_tier end as increase_past_day_tier,--増益の場合の決算短信公開後経過日数
        case when (net_income - before_net_income) / nullif(abs(before_net_income),0) < 0 then past_day_tier end as decrease_past_day_tier,--減益の場合の決算短信公開後経過日数
        case 
            when free_float_ratio < 0.002 then 1
            when free_float_ratio < 0.005 then 2
            when free_float_ratio < 0.01 then 3
            when free_float_ratio < 0.02 then 4
            when free_float_ratio >= 0.02 then 5
        end as free_float_ratio_tier,     
        case
            when avg_volume_1y = 0 then 0
            when avg_volume_1y < 1000 then 1
            when avg_volume_1y < 5000 then 2
            when avg_volume_1y < 10000 then 3
            when avg_volume_1y < 50000 then 4
            when avg_volume_1y < 100000 then 5
            when avg_volume_1y >= 100000 then 6
        end as volume_tier,
        month,
        month_diff,
        bolinger, --ボリンジャバンド 20261002追加
        nikkei_vi,
        vi_change_rate, --恐怖指数前日比
        ex_dividend_flg
    from 
        sign_add3 as t1
    left join
        minkabu as t2
        on t1.stock_code = t2.stock_code
),
point_sum as(
    select
        * except(p1,p2,p3,p4,p5,p6,p7,p8,net_income_annualized_ratio),
        p1 + p2 + p3 + p4 + p5 + p6 + p7 + p8 as weather_point, --19点満点
        case 
            when net_income_annualized_ratio < -1  then  -1
            when net_income_annualized_ratio >= 1  then 1
            else net_income_annualized_ratio
        end as net_income_annualized_ratio,--純利益÷時価総額
    from
        point_add
),
--市場全体のテクニカル指標作成用サブクエリ
market_base as(
    select
        *,
        (close - before_close) / nullif(before_close,0) as topix_return,--topix用の値動きの割合
        market_cap / nullif(sum(market_cap) over(partition by created_at,market_cap_section),0) as market_cap_rate, --topixを作る際の時価総額帯別加重 
        stddev_pop(daily_volatility) over(partition by stock_code order by created_at rows between 5 preceding and current row) as std_volatility, --銘柄によってボラティリティが異なるため銘柄ごとの標準偏差にする
        stddev_pop(daily_volatility) over(partition by stock_code order by created_at rows between 13 preceding and current row) as std_volatility2
    from
        sign_add3        
),
market_daily as(
    select
        created_at,
        count(stock_code) as ids,
        avg(close / nullif(before_close,0) -1) as daily_return,
        count(case when close - before_close > 0 then stock_code end) as up_ids,
        avg(k_value) as k_value,
        avg(d_value) as d_value,        
        round(avg(std_volatility),4) as market_volatility,
        round(avg(std_volatility2),4) as market_volatility2,  
    from
        market_base
    group by 1
),
pre_market as(
    select
        *,
        case when k_value >= d_value then 1 end as market_stocasticks,
        avg(daily_return) over(order by created_at rows between 5 preceding and current row) as short_moving_avg, 
        avg(daily_return) over(order by created_at rows between 20 preceding and current row) as long_moving_avg,
        round(sum(up_ids) over(order by created_at rows between 5 preceding and current row) / sum(ids) over(order by created_at rows between 5 preceding and current row),4) as market_breath,--上昇銘柄割合(5日平均)
        round(sum(up_ids) over(order by created_at rows between 13 preceding and current row) / sum(ids) over(order by created_at rows between 13 preceding and current row),4) as market_breath2,--上昇銘柄割合(14日平均)
        round(avg(daily_return) over(order by created_at rows between 5 preceding and current row),4) as market_return,--前日比平均(5日平均)
        round(avg(daily_return) over(order by created_at rows between 13 preceding and current row),4) as market_return2,--前日比平均(14日平均)
    from
        market_daily
),
market as(
    select
        *,
        case when short_moving_avg >= long_moving_avg then 1 end as market_moving_avg
    from
        pre_market
),
--時価総額帯別テクニカル指標用のサブクエリ
market_cap_section_daily as(
    select
        created_at,
        market_cap_section,
        avg(close / nullif(before_close,0) -1) as daily_return,
        avg(k_value) as k_value,
        avg(d_value) as d_value,
        sum(topix_return * market_cap_rate) as topix_moving_rate, --値動きの割合に加重をかけて合計する
      from
        market_base
    group by 1,2
),
topix_rate_add as(
    select
        *,
        case when k_value >= d_value then 1 end as mcs_stocasticks,
        avg(daily_return) over(partition by market_cap_section order by created_at rows between 5 preceding and current row) as short_moving_avg, 
        avg(daily_return) over(partition by market_cap_section order by created_at rows between 20 preceding and current row) as long_moving_avg,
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
),
topix_add as(
    select
        * ,
        case when short_moving_avg >= long_moving_avg then 1 end as mcs_moving_avg,
        100 * topix_rate as topix --時価総額帯別のtopix
    from
        topix_rate_add
),
mcs as(
    select
        *,
        topix / min(topix) over(partition by market_cap_section order by created_at rows between 20 preceding and current row) as mcs_bottom_relative_rate,
        topix / max(topix) over(partition by market_cap_section order by created_at rows between 20 preceding and current row) as mcs_top_relative_rate,
    from
        topix_add
),
pre_final as(
    select
        t1.* except(weather_point),
        case 
            when weather_point <= 1 then 1 --'thunder'
            when weather_point <= 5 then 2 --'rain'
            when weather_point <= 10 then 3 --'cloudy'
            when weather_point <= 16 then 4 --'partly_cloudy'
            when weather_point >= 17 then 5 --'sun'
        end as weather,
        t2.market_moving_avg, 
        t2.market_stocasticks, 
        t2.market_breath,
        t2.market_breath2, 
        t2.market_return,
        t2.market_return2, 
        t2.market_volatility,
        t2.market_volatility2, 
        t3.mcs_moving_avg, 
        t3.mcs_stocasticks,
        t3.mcs_bottom_relative_rate,
        t3.mcs_top_relative_rate,
        case when t3.market_cap_section = 'small' then  mcs_bottom_relative_rate end as mcs_small_bottom_relative_rate,
        case when t3.market_cap_section = 'mid' then  mcs_bottom_relative_rate end as mcs_mid_bottom_relative_rate,
        case when t3.market_cap_section = 'large' then  mcs_bottom_relative_rate end as mcs_large_bottom_relative_rate,
        case when t3.market_cap_section = 'small' then  mcs_top_relative_rate end as mcs_small_top_relative_rate,
        case when t3.market_cap_section = 'mid' then  mcs_top_relative_rate end as mcs_mid_top_relative_rate,
        case when t3.market_cap_section = 'large' then  mcs_top_relative_rate end as mcs_large_top_relative_rate,
    from
        point_sum as t1
    left join
        market as t2
        on t1.created_at = t2.created_at
    left join
        mcs as t3
        on t1.created_at = t3.created_at and t1.market_cap_section = t3.market_cap_section
)
select  
    * except(supervision_reason,quarter,month,month_diff),
    case
        when rsi = 0 then 0
        when rsi < 10 then 1
        when rsi < 20 then 2
        when rsi < 30 then 3
        when rsi < 40 then 4
        when rsi < 50 then 5
        when rsi < 60 then 6
        when rsi < 70 then 7
        when rsi < 80 then 8
        when rsi < 90 then 9
        when rsi >= 90 then 10
        else 11
    end as rsi_tier,
    case
        when volume_ratio < 30 then  1
        when volume_ratio < 50 then  2
        when volume_ratio < 70 then  3
        when volume_ratio < 90 then  4
        when volume_ratio < 120 then 5
        when volume_ratio < 150 then 6
        when volume_ratio < 200 then 7
        when volume_ratio < 250 then 8
        when volume_ratio < 250 then 9
        when volume_ratio < 500 then 10
        when volume_ratio < 1000 then 11
        when volume_ratio >= 1000 then 12
        else 13
    end as volume_ratio_tier,
    case
        when psychological < 10 then  1
        when psychological < 20 then  2
        when psychological < 30 then  3
        when psychological < 40 then  4
        when psychological < 50 then  5
        when psychological < 60 then  6
        when psychological < 70 then  7
        when psychological < 80 then  8
        when psychological < 90 then  9
        when psychological >= 90 then 10
        else 11
    end as psychological_tier,
    case
        when roc < -10 then  1
        when roc < -7.5 then 2
        when roc < -5 then   3
        when roc < -2.5 then 4
        when roc < -1 then   5
        when roc < 0 then    6
        when roc < 1 then    7
        when roc < 2.5 then  8
        when roc < 5 then    9
        when roc < 7.5 then  10
        when roc < 10 then   11
        when roc >= 10 then  12     
        else 13
    end as roc_tier,
    case
        when rci < -100 then 1
        when rci < -75 then  2
        when rci < -50 then  3
        when rci < -25 then  4
        when rci < 0 then    5
        when rci < 25 then   6
        when rci < 50 then   7
        when rci < 75 then   8
        when rci >= 75 then  9
        else 10
    end as rci_tier,
    case
        when short_envelope < 0.95  then 1
        when short_envelope < 0.975 then 2
        when short_envelope < 0.99  then 3
        when short_envelope < 1     then 4
        when short_envelope < 1.01  then 5
        when short_envelope < 1.025 then 6
        when short_envelope < 1.5   then 7
        when short_envelope >= 1.5  then 8
        else 9
    end as short_envelope_tier,
    case
        when envelope < 0.95  then 1
        when envelope < 0.975 then 2
        when envelope < 0.99  then 3
        when envelope < 1     then 4
        when envelope < 1.01  then 5
        when envelope < 1.025 then 6
        when envelope < 1.5   then 7
        when envelope >= 1.5  then 8
        else 9
    end as envelope_tier,
    case
        when long_envelope < 0.95  then 1
        when long_envelope < 0.975 then 2
        when long_envelope < 0.99  then 3
        when long_envelope < 1     then 4
        when long_envelope < 1.01  then 5
        when long_envelope < 1.025 then 6
        when long_envelope < 1.5   then 7
        when long_envelope >= 1.5  then 8
        else 9
    end as long_envelope_tier,
    case 
        when bottom_relative_rate < 1.05 then  1
        when bottom_relative_rate < 1.1  then  2
        when bottom_relative_rate < 1.2  then  3
        when bottom_relative_rate < 1.3  then  4
        when bottom_relative_rate < 1.4  then  5
        when bottom_relative_rate < 1.5  then  6    
        when bottom_relative_rate < 1.6  then  7    
        when bottom_relative_rate < 1.8  then  8    
        when bottom_relative_rate >= 1.8 then  9        
        else 10
    end as bottom_relative_rate_tier,
    case
        when top_relative_rate < 0.2  then 1
        when top_relative_rate < 0.3  then 2
        when top_relative_rate < 0.4  then 3
        when top_relative_rate < 0.5  then 4
        when top_relative_rate < 0.6  then 5
        when top_relative_rate < 0.7  then 6    
        when top_relative_rate < 0.8  then 7    
        when top_relative_rate < 0.9  then 8    
        when top_relative_rate >= 0.9 then 9
        else 10
    end as top_relative_rate_tier,
    case 
        when day60_bottom_relative_rate < 1.05 then  1
        when day60_bottom_relative_rate < 1.1  then  2
        when day60_bottom_relative_rate < 1.2  then  3
        when day60_bottom_relative_rate < 1.3  then  4
        when day60_bottom_relative_rate < 1.4  then  5
        when day60_bottom_relative_rate < 1.5  then  6    
        when day60_bottom_relative_rate < 1.6  then  7    
        when day60_bottom_relative_rate < 1.8  then  8    
        when day60_bottom_relative_rate >= 1.8 then  9      
        else  10
    end as day60_bottom_relative_rate_tier,
    case
        when day60_top_relative_rate < 0.2  then 1
        when day60_top_relative_rate < 0.3  then 2
        when day60_top_relative_rate < 0.4  then 3
        when day60_top_relative_rate < 0.5  then 4
        when day60_top_relative_rate < 0.6  then 5
        when day60_top_relative_rate < 0.7  then 6    
        when day60_top_relative_rate < 0.8  then 7    
        when day60_top_relative_rate < 0.9  then 8    
        when day60_top_relative_rate >= 0.9 then 9
        else 10
    end as day60_top_relative_rate_tier,
    case
        when quarter_net_income_rate < -1.5 then  1
        when quarter_net_income_rate < -1   then  2    
        when quarter_net_income_rate < -0.5 then  3    
        when quarter_net_income_rate < -0.3 then  4   
        when quarter_net_income_rate < 0.0  then  5  
        when quarter_net_income_rate < 0.3  then  6 
        when quarter_net_income_rate < 0.5  then  7 
        when quarter_net_income_rate < 1    then  8 
        when quarter_net_income_rate < 1.5  then  9 
        when quarter_net_income_rate >= 1.5 then  10
        else 11
    end as quarter_net_income_rate_tier,
    case 
        when roe < -0.1  then 1
        when roe < -0.05 then 2  
        when roe < -0.03 then 3  
        when roe < -0.01 then 4    
        when roe < 0     then 5    
        when roe < 0.01  then 6  
        when roe < 0.03  then 7
        when roe < 0.05  then 8    
        when roe < 0.07  then 9 
        when roe < 0.1   then 10 
        when roe < 0.2   then 11     
        when roe >= 0.2  then 12    
        else 13        
    end as roe_tier,
    case
        when roa < -0.1  then 1
        when roa < -0.05 then 2    
        when roa < -0.03 then 3    
        when roa < -0.01 then 4    
        when roa < 0     then 5    
        when roa < 0.01  then 6  
        when roa < 0.03  then 7
        when roa < 0.05  then 8    
        when roa < 0.07  then 9 
        when roa < 0.1   then 10
        when roa < 0.2   then 11    
        when roa >= 0.2  then 12    
        else 13 
    end as roa_tier,
    case
        when pbr < 0    then 1    
        when pbr < 0.25 then 2    
        when pbr < 0.5  then 3    
        when pbr < 0.7  then 4    
        when pbr < 1    then 5    
        when pbr < 2    then 6    
        when pbr < 3    then 7  
        when pbr < 5    then 8
        when pbr < 10   then 9    
        when pbr < 15   then 10 
        when pbr < 20   then 11 
        when pbr >= 20  then 12
        else 13
    end as pbr_tier,
    case
        when reward_rate < 0.01  then 1    
        when reward_rate < 0.02  then 2    
        when reward_rate < 0.03  then 3  
        when reward_rate < 0.04  then 4  
        when reward_rate < 0.05  then 5  
        when reward_rate >= 0.05 then 6    
        else 7
    end as reward_rate_tier,             
    case
        when market_volatility < 0.014 then  1    
        when market_volatility < 0.015 then  2    
        when market_volatility < 0.016 then  3  
        when market_volatility < 0.017 then  4  
        when market_volatility < 0.018 then  5
        when market_volatility < 0.02  then  6  
        when market_volatility < 0.04  then  7  
        when market_volatility >= 0.04 then  8     
        else 9
    end as market_volatility_tier,           
    case
        when market_breath < 0.2  then 1    
        when market_breath < 0.3  then 2    
        when market_breath < 0.4  then 3  
        when market_breath < 0.45 then 4  
        when market_breath < 0.5  then 5
        when market_breath < 0.55 then 6
        when market_breath < 0.6  then 7  
        when market_breath < 0.65 then 8
        when market_breath >= 0.6 then 9     
        else 10
    end as market_breath_tier,
    case
        when market_return < -0.02   then 1    
        when market_return < -0.01   then 2    
        when market_return < -0.005  then 3    
        when market_return < -0.0025 then 4    
        when market_return < 0       then 5  
        when market_return < 0.0025  then 6  
        when market_return < 0.005   then 7
        when market_return < 0.01    then 8  
        when market_return < 0.02    then 9  
        when market_return >= 0.02   then 10
        else 11
    end as market_return_tier,
    case
        when mcs_bottom_relative_rate < 1.025 then 1
        when mcs_bottom_relative_rate < 1.05  then 2
        when mcs_bottom_relative_rate < 1.075 then 3
        when mcs_bottom_relative_rate < 1.1   then 4
        when mcs_bottom_relative_rate < 1.2   then 5
        when mcs_bottom_relative_rate < 1.3   then 6
        when mcs_bottom_relative_rate >= 1.3  then 7        
        else 8
    end as mcs_bottom_relative_rate_tier,   
    case
        when mcs_top_relative_rate < 0.7    then 1    
        when mcs_top_relative_rate < 0.8    then 2    
        when mcs_top_relative_rate < 0.85   then 3    
        when mcs_top_relative_rate < 0.9    then 4    
        when mcs_top_relative_rate < 0.95   then 5    
        when mcs_top_relative_rate < 0.975  then 6    
        when mcs_top_relative_rate >= 0.975 then 7    
        else 8              
    end as mcs_top_relative_rate_tier,
    case 
        when day2_crease_rate < 0.9  then 1    
        when day2_crease_rate < 0.95 then 2    
        when day2_crease_rate < 0.98 then 3    
        when day2_crease_rate < 0.99 then 4    
        when day2_crease_rate < 1    then 5    
        when day2_crease_rate < 1.01 then 6    
        when day2_crease_rate < 1.02 then 7    
        when day2_crease_rate < 1.05 then 8    
        when day2_crease_rate < 1.1  then 9    
        when day2_crease_rate >= 1.1 then 10
        else 11
    end as day2_crease_rate_tier,
    case 
        when day5_crease_rate < 0.9  then 1    
        when day5_crease_rate < 0.95 then 2    
        when day5_crease_rate < 0.98 then 3    
        when day5_crease_rate < 0.99 then 4    
        when day5_crease_rate < 1    then 5    
        when day5_crease_rate < 1.01 then 6    
        when day5_crease_rate < 1.02 then 7    
        when day5_crease_rate < 1.05 then 8    
        when day5_crease_rate < 1.1  then 9    
        when day5_crease_rate >= 1.1 then 10
        else 11
    end as day5_crease_rate_tier, 
    case 
        when day20_crease_rate < 0.9  then 1    
        when day20_crease_rate < 0.95 then 2    
        when day20_crease_rate < 0.98 then 3    
        when day20_crease_rate < 0.99 then 4    
        when day20_crease_rate < 1    then 5    
        when day20_crease_rate < 1.01 then 6    
        when day20_crease_rate < 1.02 then 7    
        when day20_crease_rate < 1.05 then 8    
        when day20_crease_rate < 1.1  then 9    
        when day20_crease_rate >= 1.1 then 10
        else 11
    end as day20_crease_rate_tier,               
    case 
        when day60_crease_rate < 0.9  then 1    
        when day60_crease_rate < 0.95 then 2    
        when day60_crease_rate < 0.98 then 3    
        when day60_crease_rate < 0.99 then 4    
        when day60_crease_rate < 1    then 5    
        when day60_crease_rate < 1.01 then 6    
        when day60_crease_rate < 1.02 then 7    
        when day60_crease_rate < 1.05 then 8    
        when day60_crease_rate < 1.1  then 9    
        when day60_crease_rate >= 1.1 then 10
        else 11
    end as day60_crease_rate_tier,  
    case
        when net_income_annualized_ratio < -0.5 then 1  
        when net_income_annualized_ratio < -0.2 then 2  
        when net_income_annualized_ratio < -0.1 then 3  
        when net_income_annualized_ratio < 0    then 4  
        when net_income_annualized_ratio < 0.1  then 5  
        when net_income_annualized_ratio < 0.2  then 6  
        when net_income_annualized_ratio < 0.5  then 7  
        when net_income_annualized_ratio >= 0.5 then 8      
        else 9
    end as net_income_annualized_ratio_tier,
    case
        when volatility < 0.0075 then 1    
        when volatility < 0.01   then 2    
        when volatility < 0.0125 then 3    
        when volatility < 0.015  then 4    
        when volatility < 0.0175  then 5    
        when volatility < 0.02   then 6    
        when volatility < 0.025  then 7    
        when volatility < 0.03   then 8    
        when volatility >= 0.03  then 9   
        else 10  
    end as volatility_tier,   
    case 
        when net_income_rate < -1 then 1
        when net_income_rate < -0.5 then 2
        when net_income_rate < -0.25 then 3
        when net_income_rate < -0.1 then 4
        when net_income_rate < 0 then 5
        when net_income_rate < 0.1 then 6
        when net_income_rate < 0.25 then 7
        when net_income_rate < 0.5 then 8
        when net_income_rate < 1 then 9
        when net_income_rate >= 1 then 10
        else 11
    end as net_income_rate_tier,  --net_income_gain_flgは削除
    case 
        when nikkei_vi < 15   then 1
        when nikkei_vi < 17.5 then 2
        when nikkei_vi < 20   then 3
        when nikkei_vi < 22.5 then 4
        when nikkei_vi < 25   then 5
        when nikkei_vi < 28   then 6
        when nikkei_vi < 45   then 7
        else 6 
    end as nikkei_vi_tier, 
    case
        when vi_change_rate < -0.1  then 1
        when vi_change_rate < -0.05 then 2 
        when vi_change_rate < -0.02 then 3  
        when vi_change_rate < 0     then 4
        when vi_change_rate < 0.02  then 5
        when vi_change_rate < 0.05  then 6
        when vi_change_rate < 0.1   then 7
        when vi_change_rate < 0.15  then 8
        when vi_change_rate >= 0.15 then 9
    end as vi_change_rate_tier,   
    ifnull(supervision_reason,'null') as supervision_reason,
    ifnull(quarter,99) as quarter,
    ifnull(month,99) as month,
    ifnull(month_diff,99)  as month_diff,

from    
    pre_final
);



