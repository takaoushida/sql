
create or replace table feature_learning_dev.split_adjust as 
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
        t1.* except(split_rate),
        min(t1.period) over(partition by t1.stock_code) as min_period,        
        t1.net_assets / nullif(t1.total_assets,0) as equity_ratio,
        t2.year3_red_count,
        t2.adjust_reward
    from
        `securities_report_dev.quartely_report_for_learning` as t1
    left join
        `securities_report_dev.quartely_report_for_bi` as t2
        on t1.stock_code = t2.stock_code and t1.period = t2.period and t1.quarter = t2.quarter
),
quartely_report_row_add as(--訂正を含めて最終行を割り出す,stock_code,period,quarter,release_date,refine_flgに対して一意
    select
        * ,
        row_number() over(partition by stock_code,period,quarter order by release_date desc,refine_flg desc) as row_number
    from
        quartely_report
),
quartely_report_max_only as(--最終行のみにする 
    select
        *,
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
quartely_report_last_add as(--quartely_report_lag_addはrow_number1に絞った状態なので絞る前に対してlast~を付与
    select
        t1.*,
        t2.last_earnings,
        t2.last_operating_income,
        t2.last_ordinaly_profit,
        t2.last_net_income
    from
        quartely_report as t1
    left join
        quartely_report_lag_add as t2
    on t1.stock_code = t2.stock_code and t1.period = t2.period and t1.quarter = t2.quarter
),
--n期連続増益or損失パート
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
--quartely_reportにn期連続増益,損失を付与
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
        quartely_report_last_add as t1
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
refine_split_rate as(
    select
        *  except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate,split_release_date,real_split_date),    
        nullif(ifnull(ml_q2_split_rate,1) * ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as q1_split_rate,
        nullif(ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as q2_split_rate,
        nullif(ifnull(ml_q4_split_rate,1),1) as q3_split_rate,
        null as q4_split_rate,
        nullif(ifnull(ml_q1_split_rate,1) * ifnull(ml_q2_split_rate,1) * ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as all_split_rate,
        last_value(split_release_date ignore nulls) over(partition by stock_code order by release_date) as split_release_date,
        last_value(real_split_date ignore nulls) over(partition by stock_code order by release_date) as real_split_date,
    from
        split_add
),
each_quarter_only_split as(
    select
        * except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate,q1_reward,q2_reward,q3_reward,q4_reward), 
        q1_reward / ifnull(q1_split_rate,1) as q1_reward,
        q2_reward / ifnull(q2_split_rate,1) as q2_reward,
        q3_reward / ifnull(q3_split_rate,1) as q3_reward,
        q4_reward,
        case when release_date = split_release_date then q1_split_rate end as q1_split_rate,
        case when release_date = split_release_date then q2_split_rate end as q2_split_rate,
        case when release_date = split_release_date then q3_split_rate end as q3_split_rate,
        case when release_date = split_release_date then q4_split_rate end as q4_split_rate,
        lag(all_split_rate) over(partition by stock_code,real_split_date order by created_at) as lag_all_split_rate
    from
        refine_split_rate
),
lead_add as(
    select
        * , 
        case when all_split_rate = lag_all_split_rate then null else all_split_rate end as total_split_rate,
    from
        each_quarter_only_split  
),
confirm_total_split_rate as(
  select
      * except(total_split_rate),
      case when split_row_num = 1 and join_start_date != real_split_date then real_split_rate end as stock_amount_split_rate,
      lead(total_split_rate) over(partition by stock_code order by created_at) as total_split_rate
  from
      lead_add
),
cum_tb as(
    select
        *,
        EXP(SUM(LOG(IFNULL(real_split_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY created_at desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS cum_split_rate, --調整前株価にするための累積値
        EXP(SUM(LOG(IFNULL(stock_amount_split_rate,1))) OVER (
            PARTITION BY stock_code,join_start_date
            ORDER BY created_at 
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS stock_amount_adjust_split_rate, ----決算短信発表後、分割日以降次の決算短信までの除算をQ別に適用するための割合
        EXP(SUM(LOG(IFNULL(total_split_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY created_at desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS after_split_divide_rate --株式分割から次回決算短信まで配当を割るための割合
    from
        confirm_total_split_rate
),
lead_cum_split_rate as(
    select
        * except(cum_split_rate),
        lead(cum_split_rate,1) over(partition by stock_code order by created_at) as cum_split_rate,    
    from
        cum_tb
),
confirm_split as(
    select
        created_at,
        stock_code,
        round(close * ifnull(cum_split_rate,1),2) as before_adjust_close,
        cast(stock_amount * stock_amount_adjust_split_rate as int64) as stock_amount,
        q1_reward / after_split_divide_rate * ifnull(cum_split_rate,1) as q1_reward,
        q2_reward / after_split_divide_rate * ifnull(cum_split_rate,1) as q2_reward,
        q3_reward / after_split_divide_rate * ifnull(cum_split_rate,1) as q3_reward,
        q4_reward / after_split_divide_rate * ifnull(cum_split_rate,1) as q4_reward,
    from
        lead_cum_split_rate
)
select
    created_at,
    stock_code,
    before_adjust_close,
    stock_amount,
    ifnull(q1_reward,0) + ifnull(q2_reward,0) + ifnull(q3_reward,0) + ifnull(q4_reward,0) as adjust_reward
from
    confirm_split

