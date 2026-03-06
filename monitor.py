import time
import requests
from datetime import datetime
import redis
from pymongo import MongoClient
from cassandra.cluster import Cluster
from neo4j import GraphDatabase

def connect_databases():
    while True:
        try:
            redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)
            redis_client.ping()
            
            mongo_client = MongoClient('mongodb://localhost:27017/')
            mongo_db = mongo_client['market_intelligence']
            mongo_collection = mongo_db['raw_data']
            
            cassandra_cluster = Cluster(['localhost'])
            cassandra_session = cassandra_cluster.connect()
            
            neo4j_driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password123"))
            neo4j_driver.verify_connectivity()
            
            return redis_client, mongo_collection, cassandra_session, neo4j_driver
        except Exception as e:
            print(f"Aguardando os bancos de dados iniciarem... ({e})")
            time.sleep(10)

def setup_cassandra(session):
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS market
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}
    """)
    session.set_keyspace('market')
    session.execute("""
        CREATE TABLE IF NOT EXISTS historico_precos (
            moeda text,
            data_hora timestamp,
            preco double,
            PRIMARY KEY (moeda, data_hora)
        ) WITH CLUSTERING ORDER BY (data_hora DESC)
    """)

def setup_neo4j(driver):
    with driver.session() as session:
        session.run("MERGE (m:Moeda {nome: 'BTCUSDT'})")
        investidores = ['Joao', 'Ana', 'Carlos']
        for inv in investidores:
            session.run("""
                MERGE (i:Investidor {nome: $nome})
                WITH i
                MATCH (m:Moeda {nome: 'BTCUSDT'})
                MERGE (i)-[:ACOMPANHA]->(m)
            """, nome=inv)

def get_neo4j_investors(driver):
    with driver.session() as session:
        result = session.run("""
            MATCH (i:Investidor)-[:ACOMPANHA]->(m:Moeda {nome: 'BTCUSDT'})
            RETURN i.nome AS nome
        """)
        return [record["nome"] for record in result]

def main():
    print("Iniciando conexoes e setup da arquitetura...")
    redis_client, mongo_collection, cassandra_session, neo4j_driver = connect_databases()
    setup_cassandra(cassandra_session)
    setup_neo4j(neo4j_driver)
    print("Setup concluido! Iniciando monitoramento em tempo real...\n")
    
    symbol = 'BTCUSDT'
    url = f'https://api.binance.com/api/v3/ticker/price?symbol={symbol}'
    ttl = 10
    
    while True:
        try:
            cached_price = redis_client.get(symbol)
            
            if cached_price:
                print(f"Consultando preco do Bitcoin ({symbol})... [REDIS] Cache Hit! Valor: ${float(cached_price):,.2f}")
            else:
                print(f"Consultando preco do Bitcoin ({symbol})... [REDIS] Cache Miss! Fui na API da Binance.")
                response = requests.get(url).json()
                price = response['price']
                
                redis_client.setex(symbol, ttl, price)
                
                payload = response.copy()
                payload['data_coleta'] = datetime.now()
                mongo_collection.insert_one(payload)
                print("[MONGO] Payload bruto salvo no Data Lake.")
                
                cassandra_session.execute(
                    "INSERT INTO historico_precos (moeda, data_hora, preco) VALUES (%s, %s, %s)",
                    (symbol, datetime.now(), float(price))
                )
                print(f"[CASSANDRA] Preco de ${float(price):,.2f} gravado na serie temporal.")
                
                investors = get_neo4j_investors(neo4j_driver)
                print(f"[NEO4J] Notificando investidores: {', '.join(investors)}.")
                
        except Exception as e:
            print(f"Erro de execucao no loop: {e}")
        
        print("-" * 65)
        time.sleep(4)

if __name__ == "__main__":
    main()
