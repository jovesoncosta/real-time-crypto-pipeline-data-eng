import websocket # Para conectar ao WebSocket
import json # Para lidar com os dados em formato JSON
from kafka import KafkaProducer # Para enviar dados ao Kafka

#Configuração do Kafka 

#Inicializa o KafkaProducer
#conecta ao Kafka que está rodando via Docker em 'localhost:9092'
producer = KafkaProducer(
    bootstrap_servers='localhost:39092', # <-- TEM QUE SER A PORTA CORRETA (39092)
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

#Define o nome do canal no Kafka onde vamos publicar os dados
KAFKA_TOPIC = 'coinbase_trades'

#Funções de Callback do WebSocket
#O 'websocket-client' funciona com 'callbacks', que são funções
#que ele chama automaticamente quando certos eventos ocorrem.

def on_message(ws, message):
    data = json.loads(message) #Converte a mensagem (string JSON) em um dicionário Python

    #A nova API envia dados em "eventos" dentro do canal "market_trades"
    #Também recebemos "heartbeats", que queremos ignorar.
    #Ignora mensagens que não são do canal 'market_trades'
    if data.get('channel') != 'market_trades' or not data.get('events'):
        if data.get('channel') == 'heartbeats':
            print("[PRODUCER] Heartbeat recebido (conexão está viva).")
        return 

    #Processa cada evento na mensagem
    for event in data.get('events', []):
        #Processa cada trade individual dentro do evento
        for trade in event.get('trades', []):
            try:
                #Extrai e limpa os dados do trade
                trade_data = {
                    'product_id': trade.get('product_id'),
                    'price': float(trade.get('price')),
                    'size': float(trade.get('size')),
                    'time': trade.get('time')
                }
                
                #Log (para visualizar no terminal)
                print(f"[PRODUCER] Enviando para o Kafka: {trade_data}")
                
                #Envia a mensagem para o Kafka
                producer.send(KAFKA_TOPIC, trade_data)

            except Exception as e:
                print(f"[PRODUCER] Erro ao processar o trade: {e} - Dados: {trade}")


def on_error(ws, error):
    print(f"Erro no WebSocket: {error}")

def on_close(ws, close_status_code, close_msg):
    print("### Conexão WebSocket fechada ###")

def on_open(ws):
    print("### Conexão WebSocket aberta ###")
    
    #Mensagem de subscrição para TRANSAÇÕES (trades)
    #O canal agora se chama "market_trades", não "matches"
    subscribe_message_trades = {
        "type": "subscribe",
        "product_ids": [
            "BTC-USD",
            "ETH-USD"
        ],
        "channel": "market_trades" 
    }
    
    #Mensagem de subscrição para HEARTBEATS (recomendado pela API para manter a conexão viva)
    subscribe_message_heartbeats = {
        "type": "subscribe",
        "product_ids": [
            "BTC-USD",
            "ETH-USD"
        ],
        "channel": "heartbeats"
    }
    
    #Envia as duas mensagens de subscrição
    ws.send(json.dumps(subscribe_message_trades))
    ws.send(json.dumps(subscribe_message_heartbeats))
    
    print("Enviada subscrição para 'market_trades' e 'heartbeats'...")

#Ponto de Entrada Principal
if __name__ == "__main__":
    print("Iniciando o Producer...")
    
    #URL oficial do WebSocket da Coinbase Pro (agora Coinbase Advanced Trade)
    ws_url = "wss://advanced-trade-ws.coinbase.com"
    
    #Cria a instância do WebSocketApp
    ws = websocket.WebSocketApp(ws_url,
                              on_open=on_open,         
                              on_message=on_message,   
                              on_error=on_error,       
                              on_close=on_close)       
    
    ws.run_forever()