#!/usr/bin/env python
# coding: utf-8

# Importando bibliotecas necessárias
import os
import sqlite3
import requests
import datetime
import pandas as pd 

# Definição da função para extrair dados da API
def coffee_extrai_dados_api():

    # Obtendo a data e hora atual
    hoje = datetime.datetime.now()
    
    # Fazendo uma solicitação GET para a API do tempo (coloque aqui sua chave da API)
    dados_api = requests.get("https://www.alphavantage.co/query?function=COFFEE&interval=monthly&apikey=["ALPHAVANTAGE_API_KEY"]")

    # Convertendo a resposta da API em JSON
    coffee_dados = dados_api.json()

    # A API retorna uma série histórica em "data": [{"date": ..., "value": ...}, ...]
    serie = coffee_dados["data"]
    n = len(serie)

    # Alguns pontos vêm com value "." ou vazio (sem dado disponível naquele período).
    # Tratamos esses casos como 0.00 em vez de deixar quebrar a conversão para float.
    def trata_valor(v):
        v = (v or "").strip()
        if v in ("", "."):
            return 0.00
        return float(v)

    dicionario_dados = {
        "date": [item["date"] for item in serie],
        "value": [trata_valor(item["value"]) for item in serie],
        "name": [coffee_dados["name"]] * n,
        "interval": [coffee_dados["interval"]] * n,
        "unit": [coffee_dados["unit"]] * n,
        "timestamp_coleta": [hoje] * n
    }

    # Convertendo o dicionário em um DataFrame do Pandas
    return pd.DataFrame(dicionario_dados)

# Definição da função para verificar a qualidade dos dados
def coffee_data_quality(coffee_df_dados):
    
    # Verifica se o DataFrame está vazio
    if coffee_df_dados.empty:
        print("Os dados não foram extraídos")
        return False
    
    # Verifica se há valores nulos no DataFrame
    if coffee_df_dados.isnull().values.any():
        print("Valores ausentes detectados. Tratamento dos dados será necessário.")

# Definição da função para transformar os dados
# def coffee_transforma_dados(coffee_df_dados):
    
#     # Convertendo a coluna 'is_day' para tipo booleano
#     coffee_df_dados["is_day"] = coffee_df_dados["is_day"].astype(bool)
    
#     # Criando uma nova coluna 'ID' combinando 'timestamp' e 'temperature'
#     fcoffee_df_dados["ID"] = coffee_df_dados['timestamp'].astype(str) + "-" + coffee_df_dados["temperature"].astype(str)
    
#     return coffee_df_dados

# Definição da função para realizar a extração e transformação dos dados
def coffee_extrai_transforma():
    
    # Chamando a função de extração de dados da API
    coffee_df_dados = coffee_extrai_dados_api()
    
    # # Chamando a função de transformação dos dados
    # coffee_df_dados = coffee_transforma_dados(coffee_df_dados)

    # Chamando a função de verificação da qualidade dos dados
    coffee_data_quality(coffee_df_dados)
    
    return coffee_df_dados

# Definição da função principal para realizar o processo ETL
def coffee_processo_etl():
    
    # Chamando a função de extração e transformação dos dados
    df = coffee_extrai_transforma()
    
    # Definindo o caminho do arquivo CSV
    file_path = "/opt/airflow/dags/coffee2_dados.csv"
    
    # Verifica se o arquivo CSV já existe para decidir se inclui o cabeçalho
    header = not os.path.isfile(file_path)
    
    # Salvando o DataFrame no arquivo CSV no modo append
    df.to_csv(file_path, mode='a', index=False, header=header)

    # Conectando ao banco de dados SQLite (isso criará o arquivo de banco de dados se ele não existir)
    conn = sqlite3.connect('/opt/airflow/dags/coffee2_database.db')

    # Salvando o DataFrame no banco de dados SQLite
    df.to_sql('coffee2_tabela', conn, if_exists='append', index=False)

    # Fechando a conexão com o banco de dados
    conn.close()


