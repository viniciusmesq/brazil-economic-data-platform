import requests 
import pandas as pd
import logging

from google.cloud import storage
from google.cloud import bigquery
from pandas.api.types import (
    is_datetime64_any_dtype,
    is_float_dtype
)
from pathlib import Path



CAMINHO_ARQUIVO = Path("data/processed/dados_taxa_selic.parquet")
PROJECT_ID = "brazil-economic-data-platform"
BUCKET_NAME = "brazil-economic-data-platform"
PASTA_DESTINO = "banco_central/"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

BASE_URL = "https://api.bcb.gov.br/dados/serie"
SERIE = "bcdata.sgs.11"
DATA_INICIAL = "30/07/2021"
DATA_FINAL = "30/07/2026"

def montar_url():

    url = (
        f"{BASE_URL}/{SERIE}/dados"
        f"?formato=json"
        f"&dataInicial={DATA_INICIAL}"
        f"&dataFinal={DATA_FINAL}"
    )
    return url


def extrair_dados(url):
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    logger.info(f"Requisição realizada com sucesso. Status Code: {response.status_code}")
    dados = response.json()
    return dados

def transformar_dados(dados):
    df = pd.DataFrame(dados)
    df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y")
    df["valor"] = df["valor"].astype(float)
    return df

def validar_dataframe(df):
    logger.info("Iniciando validação do DataFrame.")

    if df.empty:
        raise ValueError("O DataFrame está vazio.")

    if df.isnull().values.any():
        raise ValueError("Existem valores nulos no DataFrame.")

    if df.duplicated().any():
        raise ValueError("Existem registros duplicados.")
    

    if not is_datetime64_any_dtype(df["data"]):
        raise ValueError("A coluna 'data' não está no formato datetime.")

    if not is_float_dtype(df["valor"]):
        raise ValueError("A coluna 'valor' não está no formato float.")

    logger.info("Validação concluida com sucesso.")


def dataframe_tratado(df):
    print(df.head())
    print()
    df.info()
    print()
    print(df.dtypes)
    

def salvar_parquet(df, caminho_arquivo):

    logger.info("Salvando arquivo Parquet...")

    df.to_parquet(caminho_arquivo, index=False) 
    logger.info("Arquivo Parquet salvo.")

def ler_parquet(caminho_arquivo):

    df = pd.read_parquet(caminho_arquivo)

    print(df.head())

    print(df.dtypes)


def enviar_para_storage(caminho_arquivo):

    logger.info("Conectando ao Cloud Storage...")

    client = storage.Client()

    bucket = client.bucket(BUCKET_NAME)

    blob = bucket.blob(
        f"{PASTA_DESTINO}{caminho_arquivo.name}"
    )

    logger.info("Enviando arquivo para o bucket...")

    blob.upload_from_filename(caminho_arquivo)

    logger.info(
        f"Upload concluído: gs://{BUCKET_NAME}/{blob.name}"
    )
def enviar_para_bigquery(caminho_arquivo):

    logger.info("Iniciando carga no BigQuery...")

    client = bigquery.Client()

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    uri = f"gs://{BUCKET_NAME}/{PASTA_DESTINO}{caminho_arquivo.name}"

    tabela_destino = f"{PROJECT_ID}.raw.taxa_selic"

    job = client.load_table_from_uri(
        uri,
        tabela_destino,
        job_config=job_config,
    )

    job.result()

    logger.info(f"Carga concluída no BigQuery: {tabela_destino}")

def main():
    url = montar_url()
    dados = extrair_dados(url)
    df = transformar_dados(dados)
    validar_dataframe(df)
    dataframe_tratado(df)

    salvar_parquet(df, CAMINHO_ARQUIVO)
    enviar_para_storage(CAMINHO_ARQUIVO)
    enviar_para_bigquery(CAMINHO_ARQUIVO)
    ler_parquet(CAMINHO_ARQUIVO)

if __name__ == "__main__":
    main()