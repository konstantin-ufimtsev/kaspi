import aiohttp.client_exceptions
import requests
from bs4 import BeautifulSoup
import asyncio
import time
from rich import print
from datetime import datetime
from dataclasses import dataclass
import psycopg2
from psycopg2.extras import execute_values
import logging
import gspread
#from oauth2client.service_account import ServiceAccountCredentials
from google.oauth2.service_account import Credentials
from gspread import Client, Spreadsheet, Worksheet, service_account
import sys
import aiohttp
from random import randint
import pandas as pd
from itertools import cycle
from loguru import logger
import random
from config import proxy_list, host, username, password, db_name, port, API_FILENAME, TABLE_LINK

logger.add(
    "log/log {time}.log",
    rotation='1 DAY',
    retention=10, #количество файлов дял хранения
    compression='zip',
    level='INFO',
    format = "{time:[DD.MM.YYYY]-[HH:mm:ss]} [{level}] {message}",
    enqueue=True #асинхронная запись
    )

table_name = 'kaspi'

@dataclass
class result_price:
    our_price : int
    min_price: int
    is_available: str
    status : str

@dataclass
class sku_data(result_price):
    sku_kaspi: str
    date: str

async_semaphore = asyncio.Semaphore(3)
async_lock = asyncio.Lock()


cookies = {
    'ks.tg': '5',
    'k_stat': '51525e3a-767c-4210-9bf7-170b76daefbf',
    'kaspi.storefront.cookie.city': '750000000',
}   

headers = {
    'Accept': 'application/json, text/*',
    'Accept-Language': 'ru,en;q=0.9',
    'Connection': 'keep-alive',
    'Content-Type': 'application/json; charset=UTF-8',
    # 'Cookie': 'ks.tg=5; k_stat=51525e3a-767c-4210-9bf7-170b76daefbf; kaspi.storefront.cookie.city=750000000',
    'Origin': 'https://kaspi.kz',
    'Referer': 'https://kaspi.kz/shop/p/nakonechnik-varteg-6086-1-sht-109125015/?c=391010000',
    'Sec-Fetch-Dest': 'empty',
    'Sec-Fetch-Mode': 'cors',
    'Sec-Fetch-Site': 'same-origin',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 YaBrowser/25.2.0.0 Safari/537.36',
    'X-KS-City': '750000000',
    'sec-ch-ua': '"Not A(Brand";v="8", "Chromium";v="132", "YaBrowser";v="25.2", "Yowser";v="2.5"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
}



MAX_ROW = 20_000 #количество строк для считывания
MAX_ATTEMPT = 5
DB_TABLENAME = 'kaspi'

#proxy_pool = cycle(proxy_list)

def clear_db_table(tablename:str):
    connection = psycopg2.connect(
                host=host,
                user=username,
                password=password,
                database=db_name,
        )
    connection.autocommit = True
    with connection.cursor() as cursor:
        logger.info(f"Очистка таблицы {tablename} базы данных")
        try:
            cursor.execute(f"DELETE FROM {tablename}")
        except Exception as ex:
            logger.info(f"Ошибка работы с базой данных: {ex}" )
        else:
            logger.info(f"Таблица {tablename} базы данных очищена")

async def write_to_db(tablename:str, input_data:list):
    try:
        connection = psycopg2.connect(
                host=host,
                user=username,
                password=password,
                database=db_name,
        )
        connection.autocommit = True

        with connection.cursor() as cursor:
            cursor.execute(
                f"""CREATE TABLE IF NOT EXISTS {tablename}(
                id SERIAL PRIMARY KEY NOT NULL,
                sku_kaspi VARCHAR,
                status VARCHAR,
                is_available VARCHAR,
                our_price REAL, 
                min_price REAL,
                date VARCHAR,
                row INTEGER
                );"""
            )
        
        with connection.cursor() as cursor:
            logger.info(f"Запись в базу данных: {input_data}")
            execute_values(cursor, f"INSERT INTO {tablename} (sku_kaspi, status, is_available, our_price, min_price, date, row) VALUES %s", input_data)

    except Exception as ex:
        logger.info(f"Ошибка работы с базой данных: {ex}" )

def export_from_db(tablename:str):
    connection = psycopg2.connect(
                host=host,
                user=username,
                password=password,
                database=db_name,
        )
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT sku_kaspi, status, is_available, our_price, min_price, date, row FROM {tablename}")
        data = cursor.fetchall()
        #df = pd.DataFrame(data, columns=['Product_code', 'Product_name', 'Product_price', 'Product_stock', 'Product_url'])
        df = pd.DataFrame(data)
        df_list = df.values.tolist()
        result = []
        for row in df_list:
            result.append(tuple(row))
        logger.info(f"Из таблицы выгружено: {len(result)}")
        logger.info(f"Выгрузка из таблицы [{tablename}] завершена")
        return result

def write_to_google_sheet(WORKSHEET_NAME: str) -> int:
    logger.info(f'Запись данных в таблицу на лист [{WORKSHEET_NAME}]')
    try:
        client = service_account(filename=API_FILENAME)
        table = client.open_by_url(url=TABLE_LINK)
        worksheet = table.worksheet(WORKSHEET_NAME)
        sku_tuple_list = export_from_db(tablename=DB_TABLENAME)
        sorted_sku_tuple_list = sorted(sku_tuple_list, key=lambda tup: tup[6])
        final_row = len(sorted_sku_tuple_list) + 1
        cell_list = worksheet.range(f'I2:N{final_row}')
        final_list = []
        for row in sorted_sku_tuple_list:
            for item in row[0:6]:
                final_list.append(item)
        i = 0
        for cell in cell_list:
            cell.value = final_list[i]
            i += 1
        worksheet.update_cells(cell_list)
    except Exception as ex:
        logger.info(f"Ошибка записи данных в гугл таблицу таблицу [{ex}]")
    return len(sku_tuple_list)

def get_url_from_googlesheet(WORKSHEET_NAME: str):
    logger.info(f'Выполняю считывание данных c листа [{WORKSHEET_NAME}]')
    try:
        client = service_account(filename=API_FILENAME)
        table = client.open_by_url(url=TABLE_LINK)
        worksheet = table.worksheet(WORKSHEET_NAME)
        print('Инфо по таблице по id: ', table)
        worksheets = table.worksheets()
        worksheets_info = {
            'count' : len(worksheets),
            'names' : [worksheet.title for worksheet in worksheets]
        }
        print((worksheets_info))
        worksheet = table.worksheet(WORKSHEET_NAME)
        values = worksheet.get(f'F2:F{MAX_ROW}')
    except Exception as ex:
        logger.info(f"Ошибка считывания адресов из таблицы [{ex}]")
    
    #преобразуем список списков в список
    result = []
    for i in values:
        result.extend(i)
    
    return result

def get_date():
    return datetime.now().strftime("%d-%m-%Y")

async def get_price_and_availablity(session:aiohttp.ClientSession, masterSku:str) -> result_price:
    #logger.info(f'Обрабатываю артикул [{masterSku}]')
    json_data = {
        'cityId': '750000000',
        'id': '105303275',
        'merchantUID': '',
        'limit': 60 , #сюда ставим offers count
        'page': 0,
        'product': {
            'brand': 'STAYER',
            'categoryCodes': [
                'Building levels',
                'Measurement tools',
                'Power tools',
                'Construction and repair',
                'Categories',
            ],
            'baseProductCodes': [],
            'groups': None,
        },
        'sortOption': 'PRICE',
        'highRating': None,
        'searchText': None,
        'zoneId': [
            'Magnum_ZONE1',
        ],
        'installationId': '-1',
    }
    
    attempt = 1
    merchants = []
    while True:
        try:
            #proxy_index = randint(0, len(proxy_list) - 1)
            #proxy = proxy_list[proxy_index]
            response = await session.post(f'https://kaspi.kz/yml/offer-view/offers/{masterSku}', cookies=cookies, headers=headers, json=json_data, timeout=10) #убрал прокски 
            response_json = await response.json()
            merchantId_exception = ['Itool', '30241283'] #партнерские merchantId - их цены не учитываются
            merchants = response_json['offers']
        except Exception as ex:
            attempt += 1
            if attempt >= MAX_ATTEMPT:
                logger.info(f'Ошибка [{ex}] получения цены и остатков товара [{masterSku}] попытка [{attempt}] из [{MAX_ATTEMPT}], ожидаение [{attempt}] секунд')
                break
            await asyncio.sleep(attempt/2)
        else:
            break
    
    if len(merchants) != 0:
        is_available = 'Да'
        status = 'Успешно'
    else:
        is_available = 'Нет'
        status = 'Нет цен'
    
    min_price = 100_000_000_000
    our_price = 0
    for merchant in merchants:
        merchantID = merchant['merchantId']
        merchant_price = merchant['price']
        if merchantID in merchantId_exception:
            our_price = merchant_price
    for merchant in merchants:
        merchantID = merchant['merchantId']
        merchant_price = merchant['price']
        if merchantID not in merchantId_exception:
            if merchant_price < min_price:
                min_price = merchant_price
    if min_price == 100_000_000_000:
        min_price = 0
    result = result_price(our_price=our_price, min_price=min_price, is_available=is_available, status=status)
    return result

async def get_sku_data(session:aiohttp.ClientSession, url:str, row: int) -> sku_data:
    async with async_semaphore:
        await asyncio.sleep(0.5)
        try:
            if '/?' in url:
                #print(url)
                code = url.rsplit('/?', maxsplit=1)[0].rsplit('-', maxsplit=1)[1]
                #print(code)
            else:
                #print(url)
                code = url.rsplit('-', maxsplit=1)[1].split('/')[0]
                #print(code)
        except Exception as ex:
            logger.info(f"Ошибка [{ex}] в адресе - [{url}]")
            temp = [('Код не получен', 'Нет цен', 'нет', 0, 0, get_date(), row)]
            await write_to_db(tablename=DB_TABLENAME, input_data=temp)
        else:
            logger.info(f"Получен код [{code}] по адресу [{url}]")
            data = await get_price_and_availablity(session=session, masterSku=code)
            sku = sku_data(
                our_price=data.our_price, 
                min_price=data.min_price, 
                is_available=data.is_available, 
                sku_kaspi=code,
                status=data.status,
                date=get_date())
            temp = [(sku.sku_kaspi, sku.status, sku.is_available, sku.our_price, sku.min_price, sku.date, row)]
            logger.info(f"Записываем в базу: {temp}")
            await write_to_db(tablename=DB_TABLENAME, input_data=temp)


async def main():
    start_time = time.time()
    logger.info(f"Время начала работы парсера [{datetime.now()}]")
    
    WORKSHEET_NAME_1 = 'Данные с kaspi.kz'
    clear_db_table(tablename=DB_TABLENAME)
    
    urls = get_url_from_googlesheet(WORKSHEET_NAME=WORKSHEET_NAME_1)
    urls_qty = len(urls) #количество собранных ссылок
    logger.info(f'Собраны ссылки в количестве [{urls_qty}]')
    async with aiohttp.ClientSession() as session:
        tasks = []
        row = 2
        for url in urls:
            tasks.append(asyncio.create_task(get_sku_data(session=session, url=url, row=row)))
            row += 1
        await asyncio.gather(*tasks)
    check_len = write_to_google_sheet(WORKSHEET_NAME=WORKSHEET_NAME_1)
    print(f'Счиатно из гугл таблицы [{urls_qty}] записанов таблицу [{check_len}]')
    if urls_qty != check_len:
        print("Ошибка работы парсера - необходим перезапуск")

    WORKSHEET_NAME_2 = 'Контроль РРЦ'
    clear_db_table(tablename=DB_TABLENAME)
    
    urls = get_url_from_googlesheet(WORKSHEET_NAME=WORKSHEET_NAME_2)
    urls_qty = len(urls) #количество собранных ссылок
    logger.info(f'Собраны ссылки в количестве [{urls_qty}]')
    #print(urls[0:10])
    async with aiohttp.ClientSession() as session:
        tasks = []
        row = 2
        for url in urls:
            tasks.append(asyncio.create_task(get_sku_data(session=session, url=url, row=row)))
            row += 1
        await asyncio.gather(*tasks)
    check_len = write_to_google_sheet(WORKSHEET_NAME=WORKSHEET_NAME_2)
    print(f'Счиатно из гугл таблицы [{urls_qty}] записанов таблицу [{check_len}]')
    if urls_qty != check_len:
        print("Ошибка работы парсера - необходим перезапуск")
    
    
    end_time = time.time()
    logger.info(f"Время окончания работы парсера [{datetime.now()}]")
    logger.info(f"Общее время работы парсера [{round((end_time-start_time)/60, ndigits=2)}] минут")
    
if __name__=="__main__":
    asyncio.run(main())