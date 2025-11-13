import threading
import queue
import requests
from bs4 import BeautifulSoup
import time

# Configuración
NUM_CONSUMIDORES = 3
COLA_MAXSIZE = 100
RESULTADOS = []
RESULTADOS_LOCK = threading.Lock()

# Estadísticas
stats = {
    'tickers_producidos': 0,
    'tickers_procesados': 0
}
stats_lock = threading.Lock()


def wikipedia_scraper(cola: queue.Queue, num_consumidores: int):
    """
    Hilo Productor: Realiza web scraping de Wikipedia para obtener
    los símbolos del S&P 500 y los coloca en la cola.
    """
    print("🕷️  [PRODUCTOR] Iniciando web scraping de Wikipedia...")
    
    try:
        # URL de la lista de empresas del S&P 500 en Wikipedia
        url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
        
        # Realizar petición HTTP
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
        response = requests.get(url, headers=headers, timeout=10)
        response.raise_for_status()
        
        # Parsear HTML con BeautifulSoup
        soup = BeautifulSoup(response.content, 'html.parser')
        
        # Encontrar la tabla de empresas (primera tabla en la página)
        tabla = soup.find('table', {'class': 'wikitable'})
        
        if not tabla:
            print("❌ [PRODUCTOR] No se encontró la tabla de empresas")
            return
        
        # Extraer todos los símbolos (primera columna de cada fila)
        filas = tabla.find_all('tr')[1:]  # Saltar el encabezado
        tickers = []
        
        for fila in filas:
            columnas = fila.find_all('td')
            if columnas:
                ticker = columnas[0].text.strip()
                tickers.append(ticker)
        
        print(f"✅ [PRODUCTOR] Se obtuvieron {len(tickers)} tickers del S&P 500")
        
        # Colocar cada ticker en la cola
        for ticker in tickers:
            cola.put(ticker)
            with stats_lock:
                stats['tickers_producidos'] += 1
            
            # Pequeña pausa para simular procesamiento gradual
            time.sleep(0.01)
        
        print(f"📦 [PRODUCTOR] Todos los tickers han sido añadidos a la cola")
        
    except requests.RequestException as e:
        print(f"❌ [PRODUCTOR] Error en la petición HTTP: {e}")
    except Exception as e:
        print(f"❌ [PRODUCTOR] Error inesperado: {e}")
    
    finally:
        # Enviar señales de terminación (None) para cada consumidor
        print(f"🛑 [PRODUCTOR] Enviando {num_consumidores} señales de terminación...")
        for _ in range(num_consumidores):
            cola.put(None)
        
        print("✅ [PRODUCTOR] Finalizó su trabajo")


def consumidor_simple(id_consumidor: int, cola: queue.Queue):
    """
    Hilo Consumidor: Extrae tickers de la cola y los muestra.
    """
    print(f"🔵 [CONSUMIDOR-{id_consumidor}] Iniciado y esperando tickers...")
    
    while True:
        try:
            # Extraer ticker de la cola (espera si está vacía)
            ticker = cola.get(timeout=1)
            
            # Verificar señal de terminación
            if ticker is None:
                print(f"🛑 [CONSUMIDOR-{id_consumidor}] Recibió señal de terminación")
                cola.task_done()
                break
            
            # Procesar el ticker (por ahora solo lo mostramos)
            print(f"   [CONSUMIDOR-{id_consumidor}] Procesando: {ticker}")
            
            # Guardar resultado de forma segura
            with RESULTADOS_LOCK:
                RESULTADOS.append(ticker)
            
            with stats_lock:
                stats['tickers_procesados'] += 1
            
            # Simular procesamiento
            time.sleep(0.05)
            
            # Marcar la tarea como completada
            cola.task_done()
            
        except queue.Empty:
            # La cola está vacía, continuar esperando
            continue
        except Exception as e:
            print(f"❌ [CONSUMIDOR-{id_consumidor}] Error: {e}")
            cola.task_done()
    
    print(f"✅ [CONSUMIDOR-{id_consumidor}] Finalizó su trabajo")


def mostrar_estadisticas(tiempo_total: float):
    """
    Muestra estadísticas finales del procesamiento.
    """
    print("\n" + "="*60)
    print("📊 ESTADÍSTICAS FINALES")
    print("="*60)
    print(f"Tickers producidos:    {stats['tickers_producidos']}")
    print(f"Tickers procesados:    {stats['tickers_procesados']}")
    print(f"Tiempo total:          {tiempo_total:.2f} segundos")
    print(f"Velocidad promedio:    {stats['tickers_procesados']/tiempo_total:.2f} tickers/segundo")
    print(f"Resultados guardados:  {len(RESULTADOS)}")
    print("="*60)
    
    # Mostrar algunos resultados de ejemplo
    if RESULTADOS:
        print("\n📋 MUESTRA DE TICKERS (primeros 20):")
        print("-"*60)
        for i, ticker in enumerate(RESULTADOS[:20], 1):
            print(f"{i:2d}. {ticker}")
        print("-"*60)


def main():
    """
    Función principal que coordina el sistema Productor-Consumidor.
    """
    print("🚀 SISTEMA PRODUCTOR-CONSUMIDOR - WEB SCRAPING")
    print("="*60)
    print()
    
    # Crear la cola principal
    cola_principal = queue.Queue(maxsize=COLA_MAXSIZE)
    
    # Registrar tiempo de inicio
    tiempo_inicio = time.time()
    
    # Crear y lanzar el hilo productor (web scraper)
    productor = threading.Thread(
        target=wikipedia_scraper,
        args=(cola_principal, NUM_CONSUMIDORES),
        name="Productor-Wikipedia"
    )
    productor.start()
    
    # Crear y lanzar los hilos consumidores
    consumidores = []
    for i in range(NUM_CONSUMIDORES):
        consumidor = threading.Thread(
            target=consumidor_simple,
            args=(i+1, cola_principal),
            name=f"Consumidor-{i+1}"
        )
        consumidor.start()
        consumidores.append(consumidor)
    
    # Esperar a que el productor termine
    productor.join()
    print("\n🏁 [MAIN] Productor ha finalizado")
    
    # Esperar a que todos los consumidores terminen
    for consumidor in consumidores:
        consumidor.join()
    
    print("🏁 [MAIN] Todos los consumidores han finalizado")
    
    # Esperar a que todas las tareas en la cola sean completadas
    cola_principal.join()
    
    # Calcular tiempo total
    tiempo_total = time.time() - tiempo_inicio
    
    # Mostrar estadísticas
    mostrar_estadisticas(tiempo_total)
    
    print("\n✅ Programa finalizado exitosamente")


if __name__ == "__main__":
    main()