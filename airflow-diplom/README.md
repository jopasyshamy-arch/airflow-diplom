# Airflow Diplom Project

## Описание проекта
DAG для загрузки данных из CSV и расчета витрины с метрикой "Средний чек"

## Структура DAG
- **Шаг 1**: Загрузка данных из CSV (14 записей)
- **Шаг 2**: Расчет витрины с метрикой "Средний чек"
- **Шаг 3**: Логирование успешного выполнения

## Метрика: Средний чек (Average Check)
Формула: `Average Check = Sales Volume / Number of Transactions`

## SQL функция
```sql
CREATE OR REPLACE FUNCTION bd_shop_dm.calculate_dm_sales()
RETURNS void AS $$
BEGIN
    INSERT INTO bd_shop_dm.dm_sales (rev_date, shop_id, shop_name, sales_volume, transaction_count, average_check)
    SELECT 
        CURRENT_DATE,
        shop_id,
        shop_name,
        SUM(sales_volume) as sales_volume,
        SUM(transaction_count) as transaction_count,
        SUM(sales_volume)::float / SUM(transaction_count) as average_check
    FROM staging_sales
    GROUP BY shop_id, shop_name;
END;
$$ LANGUAGE plpgsql;