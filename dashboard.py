import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import datetime

#Configuração do Banco de Dados##
DB_URL = "postgresql://user:password@localhost:5433/coinbase"
try:
    engine = create_engine(DB_URL)
except Exception as e:
    st.error(f"Erro ao conectar ao banco de dados: {e}")
    st.stop()

##Configuração da Página do Streamlit#
st.set_page_config(
    page_title="Dashboard Coinbase (BTC/ETH) - Acumulado",
    layout="wide",
)

#Alterado o título para refletir o foco no acumulado
st.title("📊 Dashboard Acumulado Coinbase (BTC & ETH) por Período") 

#Função para Carregar Dados ---
#VERSÃO SEM DEBUG DA QUERY
def load_data(table_name, start_dt_utc, end_dt_utc): 
    """
    Carrega os dados agregados de uma tabela específica do PostgreSQL
    dentro do intervalo de tempo UTC fornecido. FILTRA POR WINDOW_START.
    """
    if not start_dt_utc or not end_dt_utc:
         st.warning("Intervalo de tempo inválido.")
         return pd.DataFrame()
        
    try:
        #Query usa os timestamps UTC diretamente
        query = f"""
            SELECT * FROM {table_name} 
            WHERE window_start >= '{start_dt_utc.isoformat()}' AND window_start < '{end_dt_utc.isoformat()}' 
            ORDER BY window_start ASC 
        """ 
        
        
        df = pd.read_sql(query, engine, index_col='window_start')
        if df.empty:
            return pd.DataFrame() 

        df.index = pd.to_datetime(df.index, utc=True)
        df = df.sort_index() 
        df = df.loc[~df.index.duplicated(keep='last')]
        
        return df
    except Exception as e:
        st.error(f"Erro ao carregar dados da tabela '{table_name}': {e}")
        return pd.DataFrame()

#Barra Lateral para Filtros
st.sidebar.header("Filtros de Período")

default_start_date = datetime.date.today()
default_end_date = datetime.date.today()
default_start_time = datetime.time(0, 0)
now_local = datetime.datetime.now()
default_end_time = datetime.time(now_local.hour, now_local.minute)

start_date = st.sidebar.date_input("Data Inicial", value=default_start_date)
end_date = st.sidebar.date_input("Data Final", value=default_end_date)
start_time = st.sidebar.time_input("Hora Inicial", value=default_start_time)
end_time = st.sidebar.time_input("Hora Final", value=default_end_time)

start_dt_utc = None
end_dt_utc = None
try:
    local_start_dt_naive = datetime.datetime.combine(start_date, start_time)
    local_end_dt_naive = datetime.datetime.combine(end_date, end_time)
    try:
        local_tz = datetime.datetime.now().astimezone().tzinfo
        if local_tz:
             start_dt_local = local_start_dt_naive.replace(tzinfo=local_tz)
             end_dt_local = local_end_dt_naive.replace(tzinfo=local_tz)
             start_dt_utc = start_dt_local.astimezone(datetime.timezone.utc)
             end_dt_utc = end_dt_local.astimezone(datetime.timezone.utc)
        else:
            raise ValueError("Timezone local não detectado")
    except Exception as tz_error: 
        st.sidebar.warning(f"Não foi possível determinar o fuso horário local ({tz_error}). Assumindo UTC para filtros.")
        start_dt_utc = local_start_dt_naive.replace(tzinfo=datetime.timezone.utc)
        end_dt_utc = local_end_dt_naive.replace(tzinfo=datetime.timezone.utc)
except Exception as e:
    st.sidebar.error(f"Erro ao combinar data/hora: {e}")

if start_dt_utc and end_dt_utc:
    st.sidebar.write(f"Período Selecionado (UTC):")
    st.sidebar.write(f"De: {start_dt_utc.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    st.sidebar.write(f"Até: {end_dt_utc.strftime('%Y-%m-%d %H:%M:%S %Z')}")
else:
    st.sidebar.error("Intervalo de datas inválido.")

#Carregar Dados com Base nos Filtros
if start_dt_utc and end_dt_utc and start_dt_utc <= end_dt_utc:
    df_btc = load_data("btc_trades_1min", start_dt_utc, end_dt_utc)
    df_eth = load_data("eth_trades_1min", start_dt_utc, end_dt_utc)
else:
    df_btc = pd.DataFrame()
    df_eth = pd.DataFrame()

#Layout Principal do Dashboard (Foco no Acumulado)

#Métricas Acumuladas ---
col1, col2 = st.columns(2)

with col1:
    st.subheader("Acumulado no Período (BTC)") 
    if not df_btc.empty:
        total_volume_btc = df_btc['volume'].sum()
        total_value_btc = df_btc['total_value_usd'].sum()
        avg_price_period_btc = total_value_btc / total_volume_btc if total_volume_btc > 0 else 0
        total_trades_btc = df_btc['num_trades'].sum()
        
        st.metric(label="Preço Médio Ponderado", value=f"${avg_price_period_btc:,.2f}")
        st.metric(label="Volume Total", value=f"{total_volume_btc:,.4f} BTC")
        st.metric(label="Valor Total Transacionado", value=f"${total_value_btc:,.2f}")
        st.metric(label="Nº Transações Total", value=f"{total_trades_btc:.0f}")
    else:
        st.warning("Sem dados de BTC no período selecionado.")

with col2:
    st.subheader("Acumulado no Período (ETH)")
    if not df_eth.empty:
        total_volume_eth = df_eth['volume'].sum()
        total_value_eth = df_eth['total_value_usd'].sum()
        avg_price_period_eth = total_value_eth / total_volume_eth if total_volume_eth > 0 else 0
        total_trades_eth = df_eth['num_trades'].sum()

        st.metric(label="Preço Médio Ponderado", value=f"${avg_price_period_eth:,.2f}")
        st.metric(label="Volume Total", value=f"{total_volume_eth:,.4f} ETH")
        st.metric(label="Valor Total Transacionado", value=f"${total_value_eth:,.2f}")
        st.metric(label="Nº Transações Total", value=f"{total_trades_eth:.0f}")
    else:
        st.warning("Sem dados de ETH no período selecionado.")

st.markdown("---")

#Gráficos de Série Temporal
st.subheader(f"Histórico no Período Selecionado")

col_hist1, col_hist2 = st.columns(2)

with col_hist1:
    st.text("Preço Médio Ponderado por Minuto (USD)")
    btc_price = df_btc['avg_price'] if not df_btc.empty else None
    eth_price = df_eth['avg_price'] if not df_eth.empty else None
    
    if btc_price is not None or eth_price is not None:
        price_data = pd.DataFrame({'BTC-USD': btc_price, 'ETH-USD': eth_price})
    else:
        price_data = pd.DataFrame() 

    if not price_data.empty:
        st.line_chart(price_data)
    else:
         st.warning("Sem dados de preço para exibir.")

with col_hist2:
    st.text("Volume Transacionado por Minuto")
    btc_volume = df_btc['volume'] if not df_btc.empty else None
    eth_volume = df_eth['volume'] if not df_eth.empty else None

    if btc_volume is not None or eth_volume is not None:
        volume_data = pd.DataFrame({'BTC-USD': btc_volume, 'ETH-USD': eth_volume})
    else:
        volume_data = pd.DataFrame() 

    if not volume_data.empty:
        st.line_chart(volume_data)
    else:
        st.warning("Sem dados de volume para exibir.")

st.markdown("---")

#Tabela de Dados Brutos
#Checkbox definido fora do loop
show_data = st.checkbox("Mostrar dados agregados por minuto do período?", key="show_data_checkbox") 
if show_data:
    st.subheader("Dados Agregados por Minuto (BTC)")
    if not df_btc.empty:
        st.dataframe(df_btc.sort_index(ascending=False).style.format({ 
            "avg_price": "${:,.2f}", "volume": "{:,.4f}",
            "total_value_usd": "${:,.2f}", "num_trades": "{:.0f}"
        }))
    else:
        st.write("Nenhum dado de BTC para mostrar.")
        
    st.subheader("Dados Agregados por Minuto (ETH)")
    if not df_eth.empty:
        st.dataframe(df_eth.sort_index(ascending=False).style.format({
            "avg_price": "${:,.2f}", "volume": "{:,.4f}",
            "total_value_usd": "${:,.2f}", "num_trades": "{:.0f}"
        }))
    else:
        st.write("Nenhum dado de ETH para mostrar.")

st.text(f"Dados exibidos para o período selecionado. Última atualização da página: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")