--チェック1 refine_flgが立っていない,初年度と新年度を除き、quarterが4個じゃない銘柄を検知 ※refine_sheetで5以上のQはチェック除外フラグを立てている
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
        line_textsecurities_report_prd.all_summary as t1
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
refine_master as(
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
flg_add_2 as(
    select
        *,
        case when min_bool is false and max_bool is false then 1 end as mid_flg
    from
        flg_add
),
check_list as(
    select
        stock_code,
        start_period,
        count(start_quarter) as cnt
    from
        flg_add_2
    where
        nullif(refine_flg,0) is null and nullif(refine_flg2,0) is null and nullif(change_flg,0) is null and mid_flg is not null and check_pass is false
    group by 1,2
    having cnt != 4
),
check_ids as(
    select
        distinct
        stock_code
    from
        check_list
)
--確認用
select
    --xbrl,  
    t1.release_date,
    t1.stock_code,
    t1.title,
    t1.period_start_date,
    t1.period_end_date,
    t1.start_period,
    t1.start_quarter,
    t1.start_month,
    t1.text_period,
    t1.text_quarter,
    t1.release_lag_flg,    
    t1.change_flg,
    t1.scope,
    t1.refine_flg,
    t1.refine_flg2,
    t1.omit_flg,
    t1.check_pass,      
    case when t3.stock_code is not null then 'check' end as flg
from
    flg_add_2 as t1
inner join
    check_ids as t2
    using(stock_code)
left join
    check_list as t3
    on t1.stock_code = t3.stock_code and t1.start_period = t3.start_period
order by stock_code,release_date

