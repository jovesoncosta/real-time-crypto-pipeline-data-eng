# 🚀 Pipeline de Dados em Tempo Real: Transações Coinbase (BTC/ETH)

**Data:** Outubro de 2025


## 🎯 Objetivo

Este projeto implementa um pipeline de dados completo e **em tempo real** que extrai (via WebSocket), 
processa (agrega métricas por minuto com Spark Streaming) e carrega (para PostgreSQL) dados de transações de Bitcoin (BTC) e Ethereum (ETH) 
da API da Coinbase. O objetivo é demonstrar um fluxo de streaming de dados ponta a ponta usando tecnologias open-source robustas como Kafka e Spark, orquestradas via Docker, com visualização final em um dashboard interativo.


## 🏛️ Arquitetura da Solução

Esta arquitetura implementa um fluxo de streaming de dados utilizando ferramentas open-source populares, orquestradas via Docker Compose para facilidade de execução e portabilidade. 
Os dados fluem em tempo real desde a fonte (API Coinbase) até o banco de dados agregado, prontos para análise.


---

## 📁 Estrutura do Projeto

<pre>
coinbase_pipeline/
├── .gitignore             # Ficheiros e pastas ignorados pelo Git
├── dashboard.py           # Script Python/Streamlit para visualização (Postgres -> Web)
├── docker-compose.yml     # Define e configura os serviços Docker (Kafka, ZK, Postgres, Spark)
├── producer.py            # Script Python para conectar à Coinbase e produzir para o Kafka
├── processor.py           # Script PySpark para ler do Kafka, processar e escrever no Postgres
├── README.md              # Esta documentação
└── requirements.txt       # Dependências Python (para producer e dashboard)
</pre>

---


## 🛠️ Tecnologias Utilizadas

* **Linguagem:** Python 3.x (Pandas, SQLAlchemy, websocket-client, kafka-python)
* **Streaming/Fila de Mensagens:** Apache Kafka, Apache Zookeeper
* **Processamento Distribuído:** Apache Spark (PySpark)
* **Banco de Dados:** PostgreSQL
* **Orquestração/Containerização:** Docker, Docker Compose
* **Visualização:** Streamlit
* **Controle de Versão:** Git & GitHub


## ✨ Agregação de Dados

Os dados brutos de transação são processados pelo Spark Streaming e agregados em **janelas de tempo não sobrepostas (tumbling windows) de 1 minuto**. Para cada janela e cada criptomoeda (BTC/ETH), as seguintes métricas são calculadas e armazenadas:

* **Preço Médio Ponderado:** Calculado como `SUM(price * size) / SUM(size)` dentro da janela.
* **Volume Total:** `SUM(size)` dentro da janela.
* **Valor Total Transacionado (USD):** `SUM(price * size)` dentro da janela.
* **Número de Transações:** `COUNT(*)` dentro da janela.

Estes dados agregados são armazenados em tabelas separadas no PostgreSQL (`btc_trades_1min`, `eth_trades_1min`) para otimizar consultas.

## 📊 Dashboard Final

O dashboard interativo, construído com **Streamlit**, conecta-se ao PostgreSQL e permite ao utilizador:
* Selecionar um período de tempo (data/hora) para análise através de filtros na barra lateral.
* Visualizar métricas **acumuladas** (Volume Total, Valor Total, Preço Médio Ponderado, Nº Total de Transações) para o período selecionado, separadas por BTC e ETH.
* Explorar gráficos de série temporal da evolução do Preço Médio e Volume **minuto a minuto** dentro do período selecionado.
* (Opcional) Ver os dados agregados minuto a minuto em formato de tabela.

*(Nota: Adicione aqui screenshots do seu dashboard quando estiver pronto!)*
* *Visão Geral do Dashboard:* `[Inserir Screenshot 1]`
* *Análise Detalhada (Exemplo com Filtro):* `[Inserir Screenshot 2]`


## ⚙️ Como Executar o Projeto

1.  **Clonar Repositório:**
    ```bash
    git clone https://github.com/jovesoncosta/real-time-crypto-pipeline-data-eng 
    ```

2.  **Pré-requisitos:** Certifique-se de ter Docker, Docker Compose e Python 3.x instalados.

3.  **Verificar Portas:** Garanta que as portas `2182` (Zookeeper), `39092` (Kafka externo) e `5433` (Postgres) estão livres no seu computador. Se necessário, ajuste `docker-compose.yml`, `producer.py` e `dashboard.py`.

4.  **Ambiente Virtual e Dependências (Recomendado):**
    ```bash
    python -m venv venv
    # Ativar: Windows -> .\venv\Scripts\activate | Linux/macOS -> source venv/bin/activate
    pip install -r requirements.txt
    ```

5.  **(Windows) Finais de Linha:** Verifique se `processor.py` usa finais de linha Unix (`LF`).

6.  **Executar (4 Terminais):**

    * **Terminal 1 (Docker):**
        ```bash
        docker-compose down --volumes # Limpeza (opcional)
        docker-compose up -d
        docker-compose ps # Verificar se os 4 serviços estão "Up"
        ```
    * **Terminal 2 (Spark Logs):**
        ```bash
        docker-compose logs -f spark-processor
        # Esperar por: "Query de streaming iniciada. Aguardando dados..."
        ```
    * **Terminal 3 (Producer):**
        ```bash
        # Ativar venv
        python producer.py
        # Verificar: "[PRODUCER] Enviando para o Kafka: ..." sem erros
        ```
    * **Terminal 4 (Dashboard):**
        ```bash
        # Ativar venv
        streamlit run dashboard.py
        # Aceder ao URL no navegador e usar os filtros
        ```

<img width="972" height="512" alt="producer" src="https://github.com/user-attachments/assets/66a565f6-b8e4-4d1b-b0e1-7e8d5db33914" />



<img width="1479" height="563" alt="pyspark" src="https://github.com/user-attachments/assets/df0f652f-33ba-415e-8b29-5c8ae006f939" />



<img width="1902" height="967" alt="COINBASE_DASH" src="https://github.com/user-attachments/assets/dc8257f9-c88f-4a91-a282-c7ef5a1ed74e" />



<img width="1610" height="853" alt="tabela_btc" src="https://github.com/user-attachments/assets/c0dad422-40ff-4e8d-a39f-1b52b7eac6ff" />

