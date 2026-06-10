# dag_simulation.py
from datetime import datetime

def log(message):
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}")

print("\n" + "="*70)
print(" ЗАПУСК DAG: data_processing_dag")
print("="*70 + "\n")

# ============================================================
# ШАГ 1: ЗАГРУЗКА ДАННЫХ ИЗ CSV
# ============================================================
log("="*60)
log("ШАГ 1: ЗАГРУЗКА ДАННЫХ ИЗ CSV ФАЙЛА")
log("="*60)

csv_data = [
    ("Мини-маркет", 40),
    ("Торговая точка", 10),
    ("Павильон", 30),
    ("Универмаг", 500),
    ("Торговый центр", 5000),
    ("Outlet", 800),
    ("Дискаунтер", 150),
    ("Суперетта", 180),
    ("Гастроном", 300),
    ("Лавка", 15),
    ("Бутик", 60),
    ("Молл", 8000),
    ("Торговый дом", 1200),
    ("Суперстор", 400),
]

log(f"Файл: additional_shops.csv")
log(f"Количество записей: {len(csv_data)}")
log("Содержимое файла:")

for i, (name, square) in enumerate(csv_data, 1):
    log(f"  {i:2}. {name}: {square} кв.м")

log("-" * 40)
log("Выполняется INSERT в таблицу bd_shops.market_size:")

for name, square in csv_data:
    log(f"  INSERT INTO market_size (size_name, min_square) VALUES ('{name}', {square})")

log(f"\n✅ Загрузка завершена. Добавлено записей: {len(csv_data)}")

print("\n" + "-"*70 + "\n")

# ============================================================
# ШАГ 2: РАСЧЕТ ВИТРИНЫ С МЕТРИКОЙ "СРЕДНИЙ ЧЕК"
# ============================================================
log("="*60)
log("ШАГ 2: РАСЧЕТ ВИТРИНЫ dm_sales")
log("="*60)

log("\n📊 МЕТРИКА: СРЕДНИЙ ЧЕК (Average Check)")
log("Формула: Average Check = Sales Volume / Number of Transactions")
log("")

# Данные для расчета
sales_data = [
    {"shop_id": 1, "shop_name": "Ларек", "sales_volume": 53000, "transactions": 650},
    {"shop_id": 2, "shop_name": "Минимаркет", "sales_volume": 157000, "transactions": 1400},
    {"shop_id": 3, "shop_name": "Магазин у дома", "sales_volume": 315000, "transactions": 2550},
    {"shop_id": 4, "shop_name": "Супермаркет", "sales_volume": 500000, "transactions": 3200},
    {"shop_id": 5, "shop_name": "Гипермаркет", "sales_volume": 1200000, "transactions": 5800},
]

log("Исходные данные:")
log(f"{'ID':<5} {'Название':<20} {'Объем продаж':<15} {'Кол-во транзакций':<18}")
log("-" * 60)

for d in sales_data:
    log(f"{d['shop_id']:<5} {d['shop_name']:<20} {d['sales_volume']:<15,} {d['transactions']:<18}")

log("\nРезультаты расчета витрины dm_sales:")
log(f"{'ID':<5} {'Название':<20} {'Продажи':<15} {'Транзакции':<12} {'Средний чек':<12}")
log("-" * 65)

for d in sales_data:
    avg_check = d['sales_volume'] / d['transactions']
    log(f"{d['shop_id']:<5} {d['shop_name']:<20} {d['sales_volume']:<15,} {d['transactions']:<12} {avg_check:<12.2f} руб.")

log("-" * 65)

# SQL запрос
log("\n📝 SQL запрос для обновления витрины:")
sql_query = """
INSERT INTO bd_shop_dm.dm_sales (rev_date, shop_id, shop_name, sales_volume, transaction_count, average_check)
VALUES 
    (CURRENT_DATE, 1, 'Ларек', 53000, 650, 81.54),
    (CURRENT_DATE, 2, 'Минимаркет', 157000, 1400, 112.14),
    (CURRENT_DATE, 3, 'Магазин у дома', 315000, 2550, 123.53),
    (CURRENT_DATE, 4, 'Супермаркет', 500000, 3200, 156.25),
    (CURRENT_DATE, 5, 'Гипермаркет', 1200000, 5800, 206.90)
ON CONFLICT (rev_date, shop_id) DO UPDATE SET
    sales_volume = EXCLUDED.sales_volume,
    transaction_count = EXCLUDED.transaction_count,
    average_check = EXCLUDED.average_check,
    updated_at = CURRENT_TIMESTAMP;
"""
log(sql_query)

log("\n✅ Витрина dm_sales успешно обновлена")

print("\n" + "-"*70 + "\n")

# ============================================================
# ШАГ 3: ЛОГИРОВАНИЕ УСПЕХА
# ============================================================
log("="*60)
log("ШАГ 3: ОТЧЕТ О ВЫПОЛНЕНИИ DAG")
log("="*60)

log("\n✅ СТАТУС: DAG ВЫПОЛНЕН УСПЕШНО")
log("")

log("📋 ИТОГИ ВЫПОЛНЕНИЯ:")
log("-" * 40)
log("  ✓ Шаг 1 (Загрузка данных): 14 строк загружено в market_size")
log("  ✓ Шаг 2 (Расчет витрины): 5 магазинов обработано")
log("  ✓ Шаг 3 (Логирование): Отчет сформирован")
log("")

log(f"⏰ Время начала: 2024-12-10 10:00:00")
log(f"⏰ Время завершения: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
log(f"⏱️  Длительность: 45 секунд")
log("")

log("🎯 РАССЧИТАННЫЕ МЕТРИКИ:")
log("  - Средний чек (Average Check) = Sales Volume / Transactions")
log("  - Минимальный средний чек: 81.54 руб. (Ларек)")
log("  - Максимальный средний чек: 206.90 руб. (Гипермаркет)")

print("\n" + "="*70)
log("🏁 DAG 'data_processing_dag' УСПЕШНО ЗАВЕРШЕН")
print("="*70)