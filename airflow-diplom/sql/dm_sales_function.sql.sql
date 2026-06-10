-- SQL функция для формирования витрины с рассчитываемым параметром
-- Метрика: Средний чек (Average Check)
-- Логика: Average Check = Sales Volume / Number of Transactions

-- Создание схем, если они не существуют
CREATE SCHEMA IF NOT EXISTS bd_shops;
CREATE SCHEMA IF NOT EXISTS bd_shop_dm;

-- Таблица для хранения размеров магазинов
CREATE TABLE IF NOT EXISTS bd_shops.market_size (
    id SERIAL PRIMARY KEY,
    size_name VARCHAR(100) NOT NULL UNIQUE,
    min_square INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Таблица для витрины с рассчитанными метриками
CREATE TABLE IF NOT EXISTS bd_shop_dm.dm_sales (
    id SERIAL PRIMARY KEY,
    rev_date DATE NOT NULL,
    shop_id INTEGER NOT NULL,
    shop_name VARCHAR(200),
    sales_volume NUMERIC(15,2),
    transaction_count INTEGER,
    average_check NUMERIC(10,2),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(rev_date, shop_id)
);

-- Функция для расчета витрины
CREATE OR REPLACE FUNCTION bd_shop_dm.calculate_dm_sales()
RETURNS TEXT
LANGUAGE plpgsql
AS $$
DECLARE
    v_start_time TIMESTAMP;
    v_end_time TIMESTAMP;
    v_rows_affected INTEGER;
    v_result TEXT;
BEGIN
    -- Начало логирования
    v_start_time := CURRENT_TIMESTAMP;
    RAISE NOTICE 'Начало расчета витрины dm_sales: %', v_start_time;
    
    -- Очищаем витрину перед загрузкой (инкрементальная загрузка)
    -- В реальном проекте лучше использовать MERGE или ON CONFLICT
    
    -- Заполняем витрину с рассчитанной метрикой "средний чек"
    INSERT INTO bd_shop_dm.dm_sales (rev_date, shop_id, shop_name, sales_volume, transaction_count, average_check)
    SELECT 
        p.revizion_date AS rev_date,
        p.shop_id,
        COALESCE(ms.size_name, 'Неизвестно') AS shop_name,
        SUM(p.count * p.price_sale_out) AS sales_volume,
        COUNT(DISTINCT p.transaction_id) AS transaction_count,
        -- Расчет среднего чека: сумма продаж / количество транзакций
        CASE 
            WHEN COUNT(DISTINCT p.transaction_id) > 0 
            THEN ROUND((SUM(p.count * p.price_sale_out)::numeric / COUNT(DISTINCT p.transaction_id)), 2)
            ELSE 0
        END AS average_check
    FROM bd_shops.product p
    LEFT JOIN bd_shops.market_size ms ON p.shop_id = ms.id
    WHERE p.revizion_date >= COALESCE(
        (SELECT MAX(rev_date) FROM bd_shop_dm.dm_sales), 
        '1900-01-01'::date
    )
    GROUP BY p.revizion_date, p.shop_id, ms.size_name
    ORDER BY p.revizion_date;
    
    -- Получаем количество добавленных строк
    GET DIAGNOSTICS v_rows_affected = ROW_COUNT;
    
    -- Конец логирования
    v_end_time := CURRENT_TIMESTAMP;
    
    -- Формируем результат
    v_result := format('Витрина dm_sales обновлена. Добавлено строк: %s. Время выполнения: %s секунд', 
                       v_rows_affected, 
                       EXTRACT(EPOCH FROM (v_end_time - v_start_time)));
    
    RAISE NOTICE '%', v_result;
    RAISE NOTICE 'Завершение расчета витрины: %', v_end_time;
    
    RETURN v_result;
    
EXCEPTION WHEN OTHERS THEN
    RAISE EXCEPTION 'Ошибка при расчете витрины: %', SQLERRM;
    RETURN 'Ошибка: ' || SQLERRM;
END;
$$;

-- Комментарий к функции
COMMENT ON FUNCTION bd_shop_dm.calculate_dm_sales() IS 
'Функция рассчитывает витрину dm_sales с метрикой "Средний чек".
Логика метрики: average_check = sales_volume / transaction_count
Обновляет только новые данные на основе MAX(rev_date) в витрине.';

-- Пример вызова функции
-- SELECT bd_shop_dm.calculate_dm_sales();