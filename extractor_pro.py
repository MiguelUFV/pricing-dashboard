"""
Módulo extractor_pro.py
-----------------------
Pipeline de extracción de nivel de producción ("DataPipeline") para books.toscrape.com.
Cumple con el estándar PEP 8, implementa concurrencia extrema, rotación de User-Agents,
reintentos con exponential backoff, validación de datos, logs, y múltiples formatos de salida.
"""

import concurrent.futures
import logging
import random
import re
import time
from functools import wraps
from typing import List, Dict, Optional
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from requests.exceptions import RequestException

# Configuración del Logger de nivel de producción
logger = logging.getLogger("ExtractorPro")
logger.setLevel(logging.INFO)

# Formateador paramétrico para los logs
formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

# File handler (Guardar en pipeline.log)
file_handler = logging.FileHandler("pipeline.log", encoding='utf-8')
file_handler.setFormatter(formatter)

# Stream handler (Imprimir en consola)
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)

if not logger.handlers:
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

# Lista de User-Agents para evitar bloqueos básicos por fingerprinting
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/115.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/16.5 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:109.0) Gecko/20100101 Firefox/116.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Edge/115.0.1901.183"
]

# Diccionario para mapear las estrellas (texto a número)
RATING_MAP = {
    "One": 1,
    "Two": 2,
    "Three": 3,
    "Four": 4,
    "Five": 5
}


def retry_with_exponential_backoff(retries: int = 3, base_delay: float = 1.0):
    """
    Decorador personalizado que reintenta la ejecución de una función ante fallos u omisiones HTTP.
    Utiliza retardos crecientes ('exponential backoff') y un pequeño jitter de aleatoriedad.
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 0
            while attempt <= retries:
                try:
                    response = func(*args, **kwargs)
                    # Tolerancia 0 frente a Rate-Limits o errores del servidor
                    if getattr(response, 'status_code', 200) in (429, 500, 502, 503, 504):
                        raise RequestException(f"HTTP Error Status: {response.status_code}")
                    return response
                except Exception as e:
                    if attempt == retries:
                        logger.error(f"Fallo definitivo tras {retries} intentos: {e}")
                        raise
                    
                    # Cálculo de tiempo de espera dinámico
                    sleep_time = (base_delay * (2 ** attempt)) + random.uniform(0.1, 1.0)
                    logger.warning(
                        f"Detectado fallo / límite del servidor ({e}). Reintento "
                        f"{attempt + 1}/{retries} en {sleep_time:.2f} segundos..."
                    )
                    time.sleep(sleep_time)
                    attempt += 1
        return wrapper
    return decorator


class DataPipeline:
    """
    Controlador central del pipeline para la extracción, limpieza
    y generación de datasets analíticos de books.toscrape.com.
    """

    def __init__(self, base_url: str = "https://books.toscrape.com/"):
        self.base_url = base_url
        self.records: List[Dict] = []
        self.success_count = 0
        self.failure_count = 0

    @staticmethod
    def get_random_headers() -> Dict[str, str]:
        """Devuelve un User-Agent pseudo-aleatorio para esquivar bloqueos básicos."""
        return {"User-Agent": random.choice(USER_AGENTS)}

    @retry_with_exponential_backoff(retries=3, base_delay=2.0)
    def fetch_url(self, url: str) -> requests.Response:
        """
        Envía un HTTP GET tolerante a fallos, aplicando el decorador de backoff
        y rotación de headers.
        """
        # Jittering: Retraso aleatorio orgánico
        time.sleep(random.uniform(0.5, 1.5))
        
        response = requests.get(url, headers=self.get_random_headers(), timeout=15)
        
        # Saltarse excepciones ante 404 para lidiar naturalmente con el fin del catálogo
        if response.status_code != 404:
            response.raise_for_status()
        
        return response

    def parse_book_details(self, catalog_url: str, book_elem) -> Optional[Dict]:
        """
        Toma una tarjeta de libro (`article.product_pod`), extrae su información general
        e interactúa de forma secundaria con la ficha del libro para datos granulares.
        """
        try:
            # 1. Título
            title = book_elem.h3.a.get("title", "").strip()

            # 2. Precio
            price_text = book_elem.find("p", class_="price_color").text.strip()
            # Remover caracteres no numéricos o libras/euros
            price_cleaned = re.sub(r'[^\d\.]', '', price_text)
            price = float(price_cleaned) if price_cleaned else 0.0

            # 3. Rating (Número de estrellas)
            star_container = book_elem.find("p", class_="star-rating")
            rating_classes = star_container.get("class", []) if star_container else []
            string_rating = next((c for c in rating_classes if c != "star-rating"), "Zero")
            rating = RATING_MAP.get(string_rating, 0)

            # Visitar ficha de detalle para extraer Stock y Categoría real
            detail_endpoint = book_elem.h3.a.get("href")
            detail_url = urljoin(catalog_url, detail_endpoint)
            detail_resp = self.fetch_url(detail_url)
            
            if detail_resp.status_code == 404:
                return None
                
            detail_soup = BeautifulSoup(detail_resp.text, "html.parser")

            # 4. Stock
            stock_elem = detail_soup.find("p", class_="instock availability")
            stock_text = stock_elem.text.strip() if stock_elem else ""
            stock_match = re.search(r'\d+', stock_text)
            stock = int(stock_match.group()) if stock_match else 0

            # 5. Categoría (proveniente del breadcrumb de navegación superior)
            category = "General"
            breadcrumb = detail_soup.find("ul", class_="breadcrumb")
            if breadcrumb:
                lis = breadcrumb.find_all("li")
                if len(lis) >= 3:
                    category = lis[2].text.strip()

            # 6. URL imagen alta resolución
            img_container = detail_soup.find("div", class_="item active")
            img_endpoint = img_container.img["src"] if img_container and img_container.img else ""
            img_url = urljoin(detail_url, img_endpoint)

            # Diccionario compilado del producto
            record = {
                "Title": title,
                "Category": category,
                "Price": float(price),
                "Stock": int(stock),
                "Rating": int(rating),
                "Image_URL": img_url
            }

            # Validacion de datos
            # Descartar instancias cuyo precio sea 0 o no posean título válido
            if record["Price"] <= 0.0 or not record["Title"]:
                logger.debug(f"Aislado registro descartado (Validación de control de calidad): {record}")
                return None

            return record

        except Exception as e:
            logger.debug(f"Aislada falla extrayendo detalles de un libro: {e}")
            return None

    def process_catalog_page(self, page_num: int) -> List[Dict]:
        """
        Ingresa a una de las webs paginadas. Procesa cada elemento
        perteneciente al catálogo de manera estructurada.
        """
        target_url = urljoin(self.base_url, f"catalogue/page-{page_num}.html")
        logger.info(f"[+] Iniciando extracción del endpoint: {target_url}")
        
        valid_books_in_page = []
        try:
            response = self.fetch_url(target_url)
            if response.status_code == 404:
                # 404 esperado en paginaciones ciegas limitando el fin del catálogo
                return []

            soup = BeautifulSoup(response.text, "html.parser")
            book_nodes = soup.find_all("article", class_="product_pod")

            for node in book_nodes:
                data = self.parse_book_details(target_url, node)
                if data:
                    valid_books_in_page.append(data)

        except Exception as e:
            logger.error(f"Falla interrumpiendo el flujo de página completa {page_num}: {e}")
            self.failure_count += 1
            
        return valid_books_in_page

    def run(self, pag_limit: int = 5, workers: int = 5):
        """
        Arranque de ejecución global del pipeline empleando paralelismo.
        Usa ThreadPoolExecutor de concurrent.futures.
        """
        t0 = time.time()
        logger.info(f"Levantando el pipeline con capa concurrente (Workers: {workers})...")
        
        pages_range = range(1, pag_limit + 1)
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
            task_registry = {
                executor.submit(self.process_catalog_page, p_idx): p_idx 
                for p_idx in pages_range
            }
            
            for future_task in concurrent.futures.as_completed(task_registry):
                p_idx = task_registry[future_task]
                try:
                    results = future_task.result()
                    if results:
                        self.records.extend(results)
                        self.success_count += len(results)
                except Exception as ex:
                    logger.error(f"Un worker crasheó internamente durante la página {p_idx}: {ex}")

        # Métricas de ejecución y sumarios
        t1 = time.time() - t0
        logger.info(
            f"Extracción completada: {self.success_count} registros exitosos, "
            f"{self.failure_count} fallidos."
        )
        logger.info(f"Tiempo total de procesamiento con paralelismo: {t1:.2f} segundos.")

    def export_data(self):
        """
        Sección de Carga (Load) de la ETL:
        Exporta los datos recopilados en dos variantes para distintos tipos de analistas: .parquet y .xlsx.
        """
        if not self.records:
            logger.warning("No hay persistencia de datos (Dataset vacío). Saltando la exportación.")
            return

        df = pd.DataFrame(self.records)

        # 1. Salida a nivel Data Warehouse / Big Data (Parquet Compresión Máxima)
        try:
            parquet_file = "dataset_libros.parquet"
            # Tolera indistintamente los motores pyarrow/fastparquet
            df.to_parquet(parquet_file, index=False)
            logger.info(f"[EXPORTACIÓN 1] Sistema de compresión binaria aplicado -> {parquet_file}")
        except Exception as e:
            logger.error(f"Caída exportando al marco Parquet: {e}")

        # 2. Salida a nivel Analista de Negocio / Stakeholders (Excel Ejecutivo)
        try:
            excel_file = "reporte_ejecutivo.xlsx"
            top_10 = df.nlargest(10, 'Price')
            
            with pd.ExcelWriter(excel_file, engine='openpyxl') as writer:
                # Metadatos del dataset general
                df.describe(include='all').to_excel(writer, sheet_name="Resumen del Set")
                # Explotación analítica
                top_10.to_excel(writer, sheet_name="Top 10 Caros", index=False)
                
                # Resaltado con OpenPyXL para los 10 productos designados
                # Definimos el color de background dorado
                workbook = writer.book
                active_sheet = writer.sheets["Top 10 Caros"]
                
                from openpyxl.styles import PatternFill
                gold_highlight = PatternFill(start_color="FFFFD700", end_color="FFFFD700", fill_type="solid")
                
                # Coloreamos las filas de datos desde la línea 2 a la 11
                for excel_row in active_sheet.iter_rows(min_row=2, max_row=1 + len(top_10)):
                    for excel_cell in excel_row:
                        excel_cell.fill = gold_highlight
                        
            logger.info(f"[EXPORTACIÓN 2] Hoja compartida en formato directivo creada -> {excel_file}")
        except Exception as e:
            logger.error(f"Caída formateando y renderizando el output Excel: {e}")


if __name__ == "__main__":
    extractor = DataPipeline()
    # Ejecutamos con parámetros de producción
    # 50 páginas y limitando trabajadores a 5 por rate-limiting
    extractor.run(pag_limit=50, workers=5) 
    extractor.export_data()
