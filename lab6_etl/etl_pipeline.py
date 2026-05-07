import pandas as pd
import numpy as np
import sqlite3
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime
from sqlalchemy import create_engine
import logging
from sqlalchemy import create_engine, text

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class SalesETLPipeline:
    """ETL пайплайн для обработки данных о продажах"""
    
    def __init__(self, csv_path, db_path='sales.db'):
        self.csv_path = csv_path
        self.db_path = db_path
        self.raw_data = None
        self.cleaned_data = None
        self.aggregated_data = None
        
    def extract(self):

        # Этап 1: Извлечение данных из CSV-файла

        logger.info("Начало этапа EXTRACT")
        
        try:
            self.raw_data = pd.read_csv(self.csv_path)
            logger.info(f"Загружено {len(self.raw_data)} строк, {len(self.raw_data.columns)} колонок")
        except FileNotFoundError:
            logger.error(f"Файл {self.csv_path} не найден")
            raise
        except pd.errors.EmptyDataError:
            logger.error("Файл пуст")
            raise
        except Exception as e:
            logger.error(f"Ошибка загрузки")
        return self.raw_data
    
    def transform(self):

        # Этап 2: Трансформация и очистка данных

        logger.info("Начало этапа TRANSFORM")
        
        df_raw = self.raw_data.copy()
        
        df = df_raw.drop_duplicates()
        
        numeric_cols = ['quantity', 'price_per_unit']
        for col in numeric_cols:
            median_val = df[col].median()
            df[col] = df[col].fillna(median_val)
            
        text_cols = ['category', 'product_name', 'customer_name']
        for col in text_cols:
            df[col] = df[col].fillna('Unknown')
        
        logger.info(f"Заполнено пропусков: числовые - {df[numeric_cols].isna().sum().sum()}")
        
        initial_len = len(df)
        df = df[(df['quantity'] > 0) & (df['price_per_unit'] > 0)]
        removed = initial_len - len(df)
        logger.info(f"Удалено аномальных строк: {removed}")
                
        df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
        df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
        df['price_per_unit'] = pd.to_numeric(df['price_per_unit'], errors='coerce')
        
        df['total_amount'] = df['quantity'] * df['price_per_unit']
        
        df['month_year'] = df['order_date'].dt.strftime('%Y-%m')
        
        self.cleaned_data = df
        logger.info(f"После очистки: {len(df)} строк")
        
        return self.cleaned_data
    
    def aggregate(self):
        
        # Этап 3: Агрегация данных для аналитики

        logger.info("Начало этапа AGGREGATE")
        
        df = self.cleaned_data.copy()
        
        self.aggregated_data = df.groupby(['category', 'month_year']).agg({
            'quantity': 'sum',
            'total_amount': 'sum',
            'price_per_unit': 'mean',
            'order_id': 'nunique'
        }).rename(columns={
            'quantity': 'total_quantity',
            'total_amount': 'total_revenue',
            'price_per_unit': 'avg_price',
            'order_id': 'order_count'
        }).reset_index()
        
        return self.aggregated_data
    
    def load_to_sqlite(self):

        # Этап 4: Загрузка данных в SQLite базу данных

        logger.info("Начало этапа LOAD")
        
        # Создание подключения
        engine = create_engine(f'sqlite:///{self.db_path}')
        
        self.cleaned_data.to_sql('sales_cleaned', engine, if_exists='replace', index=False)
        self.aggregated_data.to_sql('sales_aggregated', engine, if_exists='replace', index=False)
        with engine.connect() as conn:
            result = conn.execute(text("SELECT name FROM sqlite_master WHERE type='table';"))
            tables = result.fetchall()
            logger.info(f"Таблицы в БД: {[t[0] for t in tables]}")
        logger.info(f"Данные загружены в {self.db_path}")
        
    def visualize(self):
        logger.info("Начало этапа VISUALIZE")
        
        # 1. График выручки по категориям (суммарно за весь период)
        category_revenue = self.aggregated_data.groupby('category')['total_revenue'].sum().sort_values(ascending=False)
        
        plt.figure(figsize=(10, 6))
        category_revenue.plot(kind='bar', color='skyblue')
        plt.title('Выручка по категориям товаров', fontsize=14)
        plt.xlabel('Категория')
        plt.ylabel('Выручка (руб.)')
        plt.xticks(rotation=45)
        plt.tight_layout()
        plt.show()
        
        # 2. Динамика продаж по месяцам (линейный график с разбивкой по категориям)
        pivot_revenue = self.aggregated_data.pivot(index='month_year', columns='category', values='total_revenue')
        
        plt.figure(figsize=(12, 6))
        for column in pivot_revenue.columns:
            plt.plot(pivot_revenue.index, pivot_revenue[column], marker='o', label=column)
        plt.title('Динамика выручки по месяцам и категориям', fontsize=14)
        plt.xlabel('Месяц')
        plt.ylabel('Выручка (руб.)')
        plt.legend(title='Категория')
        plt.grid(True, linestyle='--', alpha=0.7)
        plt.xticks(rotation=45)
        plt.tight_layout()
        plt.show()
        
        # 3. Круговая диаграмма — доля каждой категории в общей выручке
        plt.figure(figsize=(8, 8))
        plt.pie(category_revenue, labels=category_revenue.index, autopct='%1.1f%%', startangle=90, 
                colors=['#ff9999','#66b3ff','#99ff99','#ffcc99'])
        plt.title('Доля категорий в общей выручке', fontsize=14)
        plt.axis('equal')
        plt.tight_layout()
        plt.show()
        
    def run(self):
        """Запуск полного ETL-пайплайна"""
        logger.info("=" * 50)
        logger.info("ЗАПУСК ETL ПАЙПЛАЙНА")
        logger.info("=" * 50)
        
        self.extract()
        self.transform()
        self.aggregate()
        self.load_to_sqlite()
        self.visualize()
        
        logger.info("ETL пайплайн успешно завершён")


if __name__ == "__main__":
    pipeline = SalesETLPipeline('data/sales.csv', 'sales.db')
    pipeline.run()