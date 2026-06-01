# %%
import os
import pandas as pd
import requests
from datetime import datetime, timedelta
from sqlalchemy import create_engine
# %%
def cotacao_dolar():
    #Ajustando a data do dia atual para calcular o valor do dolar
    data = datetime.now() - timedelta(1)
    # Formata para MM-DD-AA
    data_formatada = data.strftime('%m-%d-%Y')

    # acessando API banco Central
    url = f"https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoDolarDia(dataCotacao=@dataCotacao)?@dataCotacao='{data_formatada}'&$top=100&$format=json"
    response = requests.get(url)
    if response.status_code == 200:
        dados = response.json()
        df = pd.DataFrame(dados['value'])
        if(df.empty): valor_dolar = 5
        else: valor_dolar = df['cotacaoVenda'][0]
    
    else:
        print("Erro ao conectar à API")
    return valor_dolar

# %%
cotacao_dolar()
# %%
def conectar_banco():
    USUARIO = 'admin'
    SENHA = 'admin'
    HOST = 'postgres_db'          # Use 'localhost' se o script rodar na sua máquina local
    PORTA = '5432'
    BANCO = 'vendas'
    #engine = create_engine(f'postgresql://{USUARIO}:{SENHA}@{HOST}:{PORTA}/{BANCO}')
        # -----------------------------------------------------------------
    # 3. IDENTIFICAÇÃO DO AMBIENTE (Via variável de ambiente)
    # -----------------------------------------------------------------
    # Busca a variável 'EXECUCAO_NO_DOCKER'. Se não existir, assume False (máquina local)
    no_docker = os.environ.get("EXECUCAO_NO_DOCKER", "False").lower() == "true"

    if no_docker:
        host_banco = "postgres_db"
        caminho_excel = "/opt/airflow/scripts/"
        print("Ambiente configurado: DOCKER CONTAINER (Usando postgres_db)")
    else:
        host_banco = "localhost"
        diretorio_atual = os.path.dirname(os.path.abspath(__file__))
        caminho_local = os.path.join(diretorio_atual, "..", "dados", "bases_salvas")
        os.makedirs(caminho_local, exist_ok=True)
        caminho_excel = caminho_local + os.sep
        print(f"Ambiente configurado: MÁQUINA LOCAL. Salvando em: {caminho_excel}")
    # -----------------------------------------------------------------
    # 4. SALVANDO NO POSTGRESQL
    # -----------------------------------------------------------------
    engine = create_engine(f'postgresql://{USUARIO}:{SENHA}@{host_banco}:5432/{BANCO}')


    return(engine,caminho_excel)


def inserir_dados(df,nome_tabela,engine):
    df.to_sql(name=nome_tabela, con=engine, if_exists='replace', index=False)
    print("Tabela '"+ nome_tabela +"' salva com sucesso!")
#%%


def pipeline_vendas():
    #lendo as bases de dados
    df_custumer_info = pd.read_csv("../dados/olist_customers_dataset.csv")
    df_geolocation = pd.read_csv("../dados/olist_geolocation_dataset.csv")
    df_order_items = pd.read_csv("../dados/olist_order_items_dataset.csv")
    df_payment = pd.read_csv("../dados/olist_order_payments_dataset.csv")
    df_reviews = pd.read_csv("../dados/olist_order_reviews_dataset.csv")
    df_order_dataset = pd.read_csv("../dados/olist_orders_dataset.csv")
    df_products = pd.read_csv("../dados/olist_products_dataset.csv")
    df_seller = pd.read_csv("../dados/olist_sellers_dataset.csv")
    df_product_category = pd.read_csv("../dados/product_category_name_translation.csv")    
    
    #Criando DataFrame de vendas por área de produto
    df_vendas_areaproduto = pd.merge(df_order_items,df_products, on ='product_id')
    df_vendas_areaproduto = pd.merge(df_vendas_areaproduto,df_payment, on ='order_id')

    #Criando DataFrame de vendas por Região baseado na compra dos clientes
    df_vendas_regiao = pd.merge(df_order_items,df_order_dataset, on ='order_id')
    df_vendas_regiao = pd.merge(df_vendas_regiao,df_custumer_info, on ='customer_id')
    df_vendas_regiao = pd.merge(df_vendas_regiao,df_payment, on ='order_id')


    #Criando DataFrame de vendas por vendedores
    df_vendas_vendedor = pd.merge(df_order_items,df_seller, on ='seller_id')
    df_vendas_vendedor = pd.merge(df_vendas_vendedor,df_payment, on ='order_id')


    #Selecionando apenas as colunas necessarias para os calculos de vendas 
    df_vendas_areaproduto = df_vendas_areaproduto[['order_item_id','price','freight_value',
                        'product_category_name','payment_sequential',
                        'payment_type','payment_value']]
    df_vendas_regiao = df_vendas_regiao[['order_item_id','price','freight_value','payment_value'
                        ,'customer_city','customer_state','customer_zip_code_prefix']]
    df_vendas_vendedor = df_vendas_vendedor[['order_item_id','price','freight_value','payment_value'
                        ,'seller_id','seller_city','seller_state']]

    #adicionando cotação de dolar para as bases e fazendo a conversão do valor pago 
    #o dolar
    valor_dolar = cotacao_dolar()

    df_vendas_areaproduto['payment_value_dolar'] = round(df_vendas_areaproduto['payment_value']/valor_dolar,2)
    df_vendas_regiao['payment_value_dolar'] = round(df_vendas_regiao['payment_value']/valor_dolar,2)
    df_vendas_vendedor['payment_value_dolar'] = round(df_vendas_vendedor['payment_value']/valor_dolar,2)

    #inciar o docker 
    #docker-compose up -d - colocar no cmd na mesma pasta em que está o arquivo docker-compose
    #acessando o banco de dados

    engine,caminho_base = conectar_banco()

    inserir_dados(df_vendas_areaproduto,"vendas_area_produto",engine)

    inserir_dados(df_vendas_regiao,"vendas_regiao",engine)

    inserir_dados(df_vendas_vendedor,"vendas_vendedor",engine)
    #configurando infos para salvar arquivos
    data = datetime.now() - timedelta(1)
    # Formata para MM-DD-AA
    data_hoje = data.strftime('%d-%m-%Y')

    df_vendas_areaproduto.to_excel(f"{caminho_base}vendas_area_produto_{data_hoje}.xlsx", index=False)
    df_vendas_regiao.to_excel(f"{caminho_base}vendas_regiao_{data_hoje}.xlsx", index=False)
    df_vendas_vendedor.to_excel(f"{caminho_base}vendas_vendedor_{data_hoje}.xlsx", index=False)
    print("Arquivos Excel gerados com sucesso!") 

# %%
    #codigo para acessar Banco de dados e inputar SQL para leitura
    df_busca = pd.read_sql_query("SELECT * FROM vendas_area_produto LIMIT 5", con=engine)
    print("\nPrimeiras 5 linhas da tabela 'vendas_area_produto':")
    print(df_busca)



if __name__ == "__main__":
    pipeline_vendas()
# %%
pipeline_vendas()
# %%
