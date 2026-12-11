create or replace table securities_report_dev.all_summary as(
with
all_summary as(--3個でfull outerでcoalesceだと予期しない挙動が発生するので別々に実行
    select
        coalesce(t1.release_date,t2.release_date) as release_date,
        coalesce(t1.stock_code,t2.stock_code) as stock_code,
        coalesce(t1.title,t2.title) as title,
        coalesce(t1.inpage_title,t2.inpage_title) as inpage_title,
        coalesce(t1.period_start_date,cast(t2.period_start_date as string)) as period_start_date,
        coalesce(t1.period_end_date,cast(t2.period_end_date as string)) as period_end_date,
        coalesce(t1.xbrl,t2.pdf) as xbrl,
        coalesce(t1.row_number,t2.row_number) as row_number,
        normalize(nullif(coalesce(t1.col_1,t2.col_1),''),NFKC) as col_1, --pdf経由は空があるしnormalizeもしてない
        normalize(nullif(coalesce(t1.col_2,t2.col_2),''),NFKC) as col_2,
        normalize(nullif(coalesce(t1.col_3,t2.col_3),''),NFKC) as col_3,
        normalize(nullif(coalesce(t1.col_4,t2.col_4),''),NFKC) as col_4,
        normalize(nullif(coalesce(t1.col_5,t2.col_5),''),NFKC) as col_5,
        normalize(nullif(coalesce(t1.col_6,t2.col_6),''),NFKC) as col_6,
        normalize(nullif(coalesce(t1.col_7,t2.col_7),''),NFKC) as col_7,
        normalize(nullif(coalesce(t1.col_8,t2.col_8),''),NFKC) as col_8,
        normalize(nullif(coalesce(t1.col_9,t2.col_9),''),NFKC) as col_9,
        normalize(nullif(coalesce(t1.col_10,t2.col_10),''),NFKC) as col_10,
        normalize(nullif(coalesce(t1.col_11,t2.col_11),''),NFKC) as col_11,
        normalize(nullif(coalesce(t1.col_12,t2.col_12),''),NFKC) as col_12        
    from
        `jpx.summary_*` as t1
        
    full outer join
        `jpx.pdf_summary_*` as t2
        on t1.release_date = t2.release_date and t1.stock_code = t2.stock_code and t1.title = t2.title and t1.row_number = t2.row_number
)
select
    coalesce(t1.release_date,t2.release_date) as release_date,
    coalesce(t1.stock_code,t2.stock_code) as stock_code,
    coalesce(t1.title,t2.title) as title,
    coalesce(t1.inpage_title,t2.inpage_title) as inpage_title,
    coalesce(t1.period_start_date,t2.period_start_date) as period_start_date,
    coalesce(t1.period_end_date,t2.period_end_date) as period_end_date,
    coalesce(t1.xbrl,t2.xbrl) as xbrl,
    coalesce(t1.row_number,t2.row_number) as row_number,
    coalesce(t1.col_1,t2.col_1) as col_1,
    coalesce(t1.col_2,t2.col_2) as col_2,
    coalesce(t1.col_3,t2.col_3) as col_3,
    coalesce(t1.col_4,t2.col_4) as col_4,
    coalesce(t1.col_5,t2.col_5) as col_5,
    coalesce(t1.col_6,t2.col_6) as col_6,
    coalesce(t1.col_7,t2.col_7) as col_7,
    coalesce(t1.col_8,t2.col_8) as col_8,
    coalesce(t1.col_9,t2.col_9) as col_9,
    coalesce(t1.col_10,t2.col_10) as col_10,
    coalesce(t1.col_11,t2.col_11) as col_11,
    coalesce(t1.col_12,t2.col_12) as col_12
from
    spreadsheet_link.refine_summary as t1
full outer join 
    all_summary as t2
    on t1.release_date = t2.release_date and t1.stock_code = t2.stock_code and t1.title = t2.title and t1.row_number = t2.row_number
);


create or replace table securities_report_dev.refine_report_master as( 
with
stock_codes as(--プロマーケットなどのデータも入っているので'グロース','スタンダード','プライム'に限定
    select code as stock_code from `stock_data_mst.stock_data_mst_tokyo_01` union distinct
    select stock_code from `stock_data_mst.delisting_20*` where stock_code != 'None' and omit_flg is not null union distinct
    select stock_code from `stock_data_mst.delisting_reason*` where market_category in('グロース','スタンダード','プライム')    
),
stock_data as(--ETFなどのデータも入ってるので上場銘柄のみにする
    select
        t1.* except(period_start_date,period_end_date),
        case when row_number = 1 then replace(period_start_date,' ','') else period_start_date end as period_start_date,
        case when row_number = 1 then replace(replace(period_end_date,'2017-02-29','2017-02-28'),' ','') else period_end_date end as period_end_date,
    from
        securities_report_dev.all_summary as t1
    inner join
        stock_codes as t2
        on t1.stock_code = t2.stock_code
),
header_tb as(--ヘッダー,単位,当期,前期の4行になっているのでヘッダーのみ取得
    select
        * except(period_start_date,period_end_date),
        case 
            when regexp_contains(period_start_date,r'年') then parse_date('%Y年%m月%d日',period_start_date)
            else cast(period_start_date as date) 
        end as period_start_date,
        case 
            when regexp_contains(period_end_date,r'年') then parse_date('%Y年%m月%d日',period_end_date)
            else cast(period_end_date as date) 
        end as period_end_date,
        substr(xbrl,strpos(xbrl,'tse-')+8,2) as gaap,
        substr(xbrl,strpos(xbrl,'tse-')+4,1) as scope, --aなら通期,qなら四半期,sなら単体(非連結)
        case when regexp_contains(title,r'訂正|変更|修正|追加|再登録|差替|レビ') then 1 end as refine_flg
    from
        stock_data
    where
        row_number = 1
),
year_replace as(--漢字の数値を置換
    select
        * except(title,inpage_title),
        replace(replace(replace(replace(replace(title,' ',''),'一','1'),'二','2'),'三','3'),'元年','1年') as title,
        replace(replace(replace(replace(replace(inpage_title,' ',''),'一','1'),'二','2'),'三','3'),'元年','1年') as inpage_title,
    from
        header_tb
),
period_add as(--西暦,決算月,quarterを取得
    select
        * ,
        --titleの各値
        CASE
            WHEN REGEXP_CONTAINS(title, r'([0-9]{4})年') THEN CAST(REGEXP_EXTRACT(title, r'([0-9]{4})年') AS INT64)            
            WHEN REGEXP_CONTAINS(title, r'令和([0-9]{1,2})年') THEN 2018 + CAST(REGEXP_EXTRACT(title, r'令和([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'平成([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(title, r'平成([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'([0-9]{4})n年') THEN CAST(REGEXP_EXTRACT(title, r'([0-9]{4})n年') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'([0-9]{4})期') THEN CAST(REGEXP_EXTRACT(title, r'([0-9]{4})期') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'([0-9]{4})月') THEN CAST(REGEXP_EXTRACT(title, r'([0-9]{4})月') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'平成([0-9]{1,2})月') THEN 1988 + CAST(REGEXP_EXTRACT(title, r'平成([0-9]{1,2})月') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'平成([0-9]{1,2})期') THEN 1988 + CAST(REGEXP_EXTRACT(title, r'平成([0-9]{1,2})期') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'成([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(title, r'成([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'平([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(title, r'平([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'([0-9]{2})年') THEN 2000 + CAST(REGEXP_EXTRACT(title, r'([0-9]{2})年') AS INT64)
        END AS title_period,
        case
            when REGEXP_CONTAINS(title, r'年([0-9]{1,2})月期') then  CAST(REGEXP_extract(title, r'年([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(title, r'年度([0-9]{1,2})月期') then  CAST(REGEXP_extract(title, r'年度([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(title, r'月([0-9]{1,2})月期') then  CAST(REGEXP_extract(title, r'月([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(title, r'年([0-9]{1,2})年期') then  CAST(REGEXP_extract(title, r'年([0-9]{1,2})年期') AS INT64)
            when REGEXP_CONTAINS(title, r'年\)([0-9]{1,2})月期') then  CAST(REGEXP_extract(title, r'年\)([0-9]{1,2})月期') AS INT64)
        end as title_period_month,
        CASE
            WHEN REGEXP_CONTAINS(title, r'第([0-9]{1})四半期') THEN CAST(REGEXP_EXTRACT(title, r'第([0-9]{1})四半期') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'第([0-9]{1})半期') THEN CAST(REGEXP_EXTRACT(title, r'第([0-9]{1})半期') AS INT64)
            WHEN REGEXP_CONTAINS(title, r'([0-9]{1})Q') THEN CAST(REGEXP_EXTRACT(title, r'([0-9]{1})Q') AS INT64)
            ELSE 4
        END AS title_quarter,--1Q~3Qは第N四半期とある。なければ4だが決算期変更の場合、確実にそうとは言えない。
        case 
            when regexp_contains(title,r'日本基準') then 'jp'
            when regexp_contains(title,r'IFRS') then 'ifrs'
        end as title_gaap,
        --inpage_titleの各値
        CASE
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{4})年') THEN CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{4})年') AS INT64)            
            WHEN REGEXP_CONTAINS(inpage_title, r'令和([0-9]{1,2})年') THEN 2018 + CAST(REGEXP_EXTRACT(inpage_title, r'令和([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'平成([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(inpage_title, r'平成([0-9]{1,2})年') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{4})n年') THEN CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{4})n年') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{4})期') THEN CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{4})期') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{4})月') THEN CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{4})月') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'平成([0-9]{1,2})月') THEN 1988 + CAST(REGEXP_EXTRACT(inpage_title, r'平成([0-9]{1,2})月') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'平成([0-9]{1,2})期') THEN 1988 + CAST(REGEXP_EXTRACT(inpage_title, r'平成([0-9]{1,2})期') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'成([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(inpage_title, r'成([0-9]{1,2})年') AS INT64) --※「平」が抜けてるケース
            WHEN REGEXP_CONTAINS(inpage_title, r'平([0-9]{1,2})年') THEN 1988 + CAST(REGEXP_EXTRACT(inpage_title, r'平([0-9]{1,2})年') AS INT64) --※「成」が抜けてるケース
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{2})年') THEN 2000 + CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{2})年') AS INT64)
            --else cast(format_date('%Y',release_date) as int64)
        END AS inpage_period,
        case
            when REGEXP_CONTAINS(inpage_title, r'年([0-9]{1,2})月期') then  CAST(REGEXP_extract(inpage_title, r'年([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(inpage_title, r'年度([0-9]{1,2})月期') then  CAST(REGEXP_extract(inpage_title, r'年度([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(inpage_title, r'月([0-9]{1,2})月期') then  CAST(REGEXP_extract(inpage_title, r'月([0-9]{1,2})月期') AS INT64)
            when REGEXP_CONTAINS(inpage_title, r'年([0-9]{1,2})年期') then  CAST(REGEXP_extract(inpage_title, r'年([0-9]{1,2})年期') AS INT64)
            when REGEXP_CONTAINS(inpage_title, r'年\)([0-9]{1,2})月期') then  CAST(REGEXP_extract(inpage_title, r'年\)([0-9]{1,2})月期') AS INT64)
        end as inpage_period_month,
        CASE
            WHEN REGEXP_CONTAINS(inpage_title, r'第([0-9]{1})四半期') THEN CAST(REGEXP_EXTRACT(inpage_title, r'第([0-9]{1})四半期') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'第([0-9]{1})半期') THEN CAST(REGEXP_EXTRACT(inpage_title, r'第([0-9]{1})半期') AS INT64)
            WHEN REGEXP_CONTAINS(inpage_title, r'([0-9]{1})Q') THEN CAST(REGEXP_EXTRACT(inpage_title, r'([0-9]{1})Q') AS INT64)
        END AS inpage_quarter,    
        case 
            when regexp_contains(title,r'日本基準') then 'jp'
            when regexp_contains(title,r'IFRS') then 'ifrs'
        end as inpage_gaap,
        extract(year from period_start_date) as start_period,
        extract(month from date_add(period_start_date,interval -1 day)) as start_month
    from
        year_replace
),
coalesce_period as(--基本的にinpageの方が正しいがinpageは取得できていないことがある
    select 
        * ,  
        coalesce(inpage_period,title_period) as text_period,
        coalesce(inpage_period_month,title_period_month) as text_month, --2026年時点でtitleとinpageが異なるのが3行あり、いずれもinpageが正しい
        coalesce(inpage_quarter,title_quarter) as text_quarter,--とりあえずのQ
        coalesce(inpage_gaap,title_gaap) as text_gaap,
        date_diff(period_end_date,period_start_date,day) as start_end_diff,
        date_diff(release_date,period_end_date,day) as end_release_lag,      
    from
        period_add
    where
        not regexp_contains(title,r'説明資料|説明会資料|決算説明会|SUMMARY|投資家QA')
    
),
quarter_add as(
    select
        *,
        case 
            when start_end_diff < 110 then 1
            when start_end_diff < 220 then 2
            when start_end_diff < 330 then 3
            when start_end_diff < 440 then 4
        end as start_quarter,
        case when end_release_lag >= 50 then 1 end as release_lag_flg,
        case 
            when text_quarter = 1 and start_end_diff <= 60 then 1 
            when text_quarter = 2 and start_end_diff <= 150 then 1
            when text_quarter = 3 and start_end_diff <= 240 then 1
            when text_quarter = 4 and start_end_diff <= 330 then 1
        end as pre_short_flg,   
        false as omit_flg,
        false as check_pass     
    from
    coalesce_period as t1

),
refine_master as(--refine_masterはstart_month,quarterが欠落しているのを補完している
    select
        coalesce(t1.release_date,t2.release_date) as release_date,
        coalesce(t1.stock_code,t2.stock_code) as stock_code,
        coalesce(t1.title,t2.title) as title,
        t2.xbrl,        
        coalesce(t1.start_period,t2.start_period) as start_period,
        coalesce(t1.start_month,t2.start_month) as start_month,
        coalesce(t1.start_quarter,t2.start_quarter) as start_quarter,
        nullif(coalesce(t1.refine_flg,t2.refine_flg),0) as refine_flg,
        t2.* except(release_date,stock_code,title,xbrl,start_period,start_month,refine_flg,start_quarter,omit_flg,check_pass),
        coalesce(t1.omit_flg,t2.omit_flg) as omit_flg,
        coalesce(t1.check_pass,t2.check_pass) as check_pass,
        t1.change_flg,
        t1.refine_flg2
    from
        spreadsheet_link.refine_master as t1
    full outer join
        quarter_add as t2
        using(release_date,stock_code,title)
),
flg_add as(
    select
        * except(change_flg,refine_flg2),
        coalesce(change_flg,sum(pre_short_flg) over(partition by stock_code,start_period)) as change_flg,
        coalesce(refine_flg2,case when count(stock_code) over(partition by stock_code,start_period,start_quarter,refine_flg order by release_date) != 1 then 1 end) as refine_flg2,
        start_period = min(start_period) over(partition by stock_code) as min_bool,
        start_period = max(start_period) over(partition by stock_code) as max_bool,        
    from
        refine_master
    where
        omit_flg is false 
),
flg_add_2 as(--periodとquarterをconcat,refine_flgどちらかが立っていてxbrlがないならrefineできないので除外
    select
        *,
        case when min_bool is false and max_bool is false then 1 end as mid_flg,
        concat(cast(start_period as string),case when start_quarter <10 then '0' else '' end,cast(start_quarter as string)) as period_quarter
    from
        flg_add
    where
        not ((refine_flg is not null or refine_flg2 is not null) and xbrl is null)
),
current_version_add as(--当該行までで最大のperiod_quarterが現行版なのでcurrent_versionとする
    select
        *,
        parse_date('%Y%m',period_quarter) as created_start_date, --xbrlがなく、期間開始日終了日がない行のために開始日を生成
        max(period_quarter) over(partition by stock_code order by release_date,refine_flg,refine_flg2) as current_version, 
    from
        flg_add_2
),
next_release_date_add as(--現行版の修正以外は参照する必要がないのでcurrent_version以外の行を除外
    select
        *,
        case 
            when text_quarter = 1 then date_add(date_add(created_start_date,interval +4 month),interval -1 day)
            when text_quarter = 2 then date_add(date_add(created_start_date,interval +7 month),interval -1 day)
            when text_quarter = 3 then date_add(date_add(created_start_date,interval +10 month),interval -1 day)
            when text_quarter = 4 then date_add(date_add(created_start_date,interval +13 month),interval -1 day)
            when text_quarter = 5 then date_add(date_add(created_start_date,interval +16 month),interval -1 day)
            when text_quarter = 6 then date_add(date_add(created_start_date,interval +19 month),interval -1 day)
            when text_quarter = 7 then date_add(date_add(created_start_date,interval +22 month),interval -1 day)
        end as created_end_date,
        case
            when release_date = max(release_date) over(partition by stock_code) then date_add(current_date('Asia/Tokyo'),interval +1 day)
            else lead(release_date,1) over(partition by stock_code order by release_date,refine_flg,refine_flg2) 
        end as next_release_date,
    from
        current_version_add
    where
        period_quarter = current_version 
),
confirm_period_date as(--ここでxbrlがなくてもperiod_start_date,end_dateが付与される
    select
        release_date,
        release_date as join_start_date,
        date_add(next_release_date,interval -1 day) as join_end_date,
        coalesce(period_start_date,created_start_date) as period_start_date,
        coalesce(period_end_date,created_end_date) as period_end_date,
        stock_code,
        title,
        inpage_title,
        xbrl,
        start_period as period,
        start_month as period_month,
        start_quarter as quarter,
        refine_flg,
        refine_flg2,
        change_flg
    from
        next_release_date_add
    where
        release_date != next_release_date --同日に修正があるならその行は不要
),
lead_end as(
    select
        *,
        lag(period_end_date,1) over(partition by stock_code order by release_date,refine_flg,refine_flg2) as last_end_date    
    from
        confirm_period_date
)
select 
    * except(last_end_date),
    case 
        when last_end_date is not null then date_add(last_end_date,interval 1 day) 
        else date_add(period_start_date,interval (quarter - 1) * 3 month)
    end as quarter_start_date,    
    period_end_date as quarter_end_date,
    timestamp_add(current_timestamp(),interval +9 hour) as updated_at
from 
    lead_end
)