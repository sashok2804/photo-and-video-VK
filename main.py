import os
import requests
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from queue import Queue
import time
import json
import re
import glob
from urllib.parse import urlparse, parse_qs, unquote
import logging
from typing import Dict, List, Optional, Tuple, Union
from tqdm import tqdm
import sys

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SkipController:
    """Контроллер для пропуска файлов"""
    
    def __init__(self):
        self.skip_current = False
        self.skip_all = False
        self.running = True
        self.lock = threading.Lock()
    
    def start_input_listener(self):
        """Запускает слушатель команд пользователя"""
        def listen():
            print("\n" + "="*60)
            print("⌨️  Команды управления во время скачивания:")
            print("   's' + Enter = пропустить текущий файл")
            print("   'q' + Enter = завершить скачивание")
            print("   'h' + Enter = показать эту справку")
            print("="*60 + "\n")
            
            while self.running:
                try:
                    cmd = input().strip().lower()
                    with self.lock:
                        if cmd == 's':
                            self.skip_current = True
                            print("⏭️  Пропускаем текущий файл...")
                        elif cmd == 'q':
                            self.skip_all = True
                            print("🛑 Завершаем скачивание...")
                            break
                        elif cmd == 'h':
                            print("\n⌨️  Команды:")
                            print("   's' = пропустить текущий файл")
                            print("   'q' = завершить скачивание")
                            print("   'h' = показать справку\n")
                except (EOFError, KeyboardInterrupt):
                    break
        
        thread = threading.Thread(target=listen, daemon=True)
        thread.start()
        return thread
    
    def should_skip_current(self) -> bool:
        """Проверяет нужно ли пропустить текущий файл"""
        with self.lock:
            if self.skip_current:
                self.skip_current = False
                return True
            return False
    
    def should_stop_all(self) -> bool:
        """Проверяет нужно ли остановить все скачивание"""
        with self.lock:
            return self.skip_all
    
    def stop(self):
        """Останавливает контроллер"""
        with self.lock:
            self.running = False


class CurlParser:
    """Парсер curl команд для создания конфигурации"""
    
    @staticmethod
    def parse_curl_command(curl_command: str) -> Dict:
        """Парсит curl команду и извлекает необходимые параметры"""
        config = {
            'cookies': {},
            'headers': {},
            'params': {},
            'data': {},
            'url': ''
        }
        
        try:
            # Извлекаем URL
            url_match = re.search(r"curl\s+'([^']+)'", curl_command)
            if url_match:
                full_url = url_match.group(1)
                parsed_url = urlparse(full_url)
                config['url'] = f"{parsed_url.scheme}://{parsed_url.netloc}{parsed_url.path}"
                
                # Извлекаем параметры URL
                if parsed_url.query:
                    config['params'] = dict(parse_qs(parsed_url.query, keep_blank_values=True))
                    # Убираем списки для единичных значений
                    for key, value in config['params'].items():
                        if isinstance(value, list) and len(value) == 1:
                            config['params'][key] = value[0]
            
            # Извлекаем заголовки
            header_pattern = r"-H\s+'([^:]+):\s*([^']+)'"
            headers = re.findall(header_pattern, curl_command)
            for header_name, header_value in headers:
                config['headers'][header_name] = header_value
            
            # Извлекаем cookies
            cookie_match = re.search(r"-b\s+\$?'([^']+)'", curl_command)
            if cookie_match:
                cookie_string = cookie_match.group(1)
                cookie_string = cookie_string.replace('\\u0021', '!')  # Декодируем unicode
                
                for cookie in cookie_string.split(';'):
                    cookie = cookie.strip()
                    if '=' in cookie:
                        name, value = cookie.split('=', 1)
                        config['cookies'][name.strip()] = value.strip()
            
            # Извлекаем data
            data_match = re.search(r"--data-raw\s+'([^']+)'", curl_command)
            if data_match:
                data_string = unquote(data_match.group(1))
                for pair in data_string.split('&'):
                    if '=' in pair:
                        key, value = pair.split('=', 1)
                        config['data'][key] = value
            
            return config
            
        except Exception as e:
            logger.error(f"Ошибка при парсинге curl команды: {e}")
            return config
    
    @staticmethod
    def save_config_to_file(config: Dict, filename: str = 'vk_config.json'):
        """Сохраняет конфигурацию в JSON файл"""
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(config, f, indent=4, ensure_ascii=False)
            logger.info(f"Конфигурация сохранена в файл: {filename}")
        except Exception as e:
            logger.error(f"Ошибка при сохранении конфигурации: {e}")
    
    @staticmethod
    def load_config_from_file(filename: str = 'vk_config.json') -> Optional[Dict]:
        """Загружает конфигурацию из JSON файла"""
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                config = json.load(f)
            logger.info(f"Конфигурация загружена из файла: {filename}")
            return config
        except FileNotFoundError:
            logger.error(f"Файл конфигурации {filename} не найден")
            return None
        except Exception as e:
            logger.error(f"Ошибка при загрузке конфигурации: {e}")
            return None


class VKMediaDownloader:
    # Приоритет качества видео (от лучшего к худшему)
    VIDEO_QUALITY_PRIORITY = ['mp4_720', 'mp4_480', 'mp4_360', 'mp4_240', 'mp4_144']
    
    def __init__(self, cookies, headers, params, data, folder_path, max_workers=5, mode='photo'):
        self.cookies = cookies
        self.headers = headers
        self.params = params
        self.data = data.copy()
        self.folder_path = folder_path
        self.max_workers = max_workers
        self.mode = mode.lower()  # 'photo', 'video', 'both'
        self.api_url = 'https://api.vk.com/method/messages.getHistoryAttachments'
        self.download_queue = Queue()
        self.downloaded_count = 0
        self.skipped_count = 0
        self.failed_count = 0
        self.lock = threading.Lock()
        self.skip_controller = SkipController()
        
        # Создаем папки если не существуют
        self._create_folders()
        
        # Проверяем режим
        if self.mode not in ['photo', 'video', 'both']:
            logger.warning(f"Неизвестный режим '{mode}', используется 'both'")
            self.mode = 'both'

    def _create_folders(self):
        """Создает необходимые папки"""
        if not os.path.exists(self.folder_path):
            os.makedirs(self.folder_path)
            logger.info(f"Создана папка: {self.folder_path}")
        
        if self.mode in ['photo', 'both']:
            photo_folder = os.path.join(self.folder_path, 'photos')
            if not os.path.exists(photo_folder):
                os.makedirs(photo_folder)
                logger.info(f"Создана папка для фото: {photo_folder}")
        
        if self.mode in ['video', 'both']:
            video_folder = os.path.join(self.folder_path, 'videos')
            if not os.path.exists(video_folder):
                os.makedirs(video_folder)
                logger.info(f"Создана папка для видео: {video_folder}")

    def download_file(self, url: str, save_path: str, file_id: Union[str, int], file_type: str) -> bool:
        """Скачивает один файл с красивым прогресс-баром"""
        file_name = os.path.basename(save_path)
        
        # Проверяем нужно ли остановить все скачивание
        if self.skip_controller.should_stop_all():
            return False
        
        try:
            # Создаем заголовки для скачивания файлов
            download_headers = {
                'User-Agent': self.headers.get('user-agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36'),
                'Accept': '*/*',
                'Accept-Language': self.headers.get('accept-language', 'ru,en;q=0.9'),
                'Accept-Encoding': 'gzip, deflate, br',
                'Referer': 'https://vk.com/',
                'Origin': 'https://vk.com',
                'Sec-Fetch-Dest': 'empty',
                'Sec-Fetch-Mode': 'cors',
                'Sec-Fetch-Site': 'cross-site',
                'Sec-Ch-Ua': self.headers.get('sec-ch-ua', '"Not)A;Brand";v="8", "Chromium";v="138"'),
                'Sec-Ch-Ua-Mobile': '?0',
                'Sec-Ch-Ua-Platform': self.headers.get('sec-ch-ua-platform', '"Windows"'),
            }
            
            # Используем session для сохранения cookies
            session = requests.Session()
            session.cookies.update(self.cookies)
            
            response = session.get(url, headers=download_headers, timeout=60, stream=True)
            
            if response.status_code == 200:
                # Получаем размер файла если доступен
                total_size = int(response.headers.get('content-length', 0))
                
                # Создаем прогресс-бар только для видео или если размер неизвестен
                show_progress = file_type == 'video' or total_size == 0
                
                progress_bar = None
                if show_progress:
                    # Сокращаем имя файла для прогресс-бара
                    display_name = file_name[:50] + "..." if len(file_name) > 50 else file_name
                    progress_bar = tqdm(
                        total=total_size if total_size > 0 else None,
                        unit='B',
                        unit_scale=True,
                        unit_divisor=1024,
                        desc=f"{file_type.upper()}: {display_name}",
                        ascii=True,
                        ncols=100,
                        leave=False
                    )
                
                downloaded = 0
                with open(save_path, 'wb') as file:
                    for chunk in response.iter_content(chunk_size=8192):
                        # Проверяем команды пропуска
                        if self.skip_controller.should_skip_current():
                            if progress_bar:
                                progress_bar.close()
                            # Удаляем частично скачанный файл
                            file.close()
                            if os.path.exists(save_path):
                                os.remove(save_path)
                            
                            with self.lock:
                                self.skipped_count += 1
                            
                            tqdm.write(f"⏭️  Пропущен: {file_type}_{file_id}")
                            return False
                        
                        if self.skip_controller.should_stop_all():
                            if progress_bar:
                                progress_bar.close()
                            return False
                        
                        if chunk:
                            file.write(chunk)
                            downloaded += len(chunk)
                            
                            if progress_bar:
                                progress_bar.update(len(chunk))
                
                if progress_bar:
                    progress_bar.close()
                
                with self.lock:
                    self.downloaded_count += 1
                    file_size = downloaded / (1024 * 1024)  # MB
                
                tqdm.write(f"✅ Скачано {self.downloaded_count}: {file_type}_{file_id} ({file_size:.2f} MB)")
                return True
            else:
                tqdm.write(f"❌ Ошибка скачивания {url}: статус {response.status_code}")
                # Попробуем с минимальными заголовками
                if response.status_code in [400, 403]:
                    tqdm.write(f"🔄 Пробуем скачать с базовыми заголовками...")
                    simple_headers = {
                        'User-Agent': download_headers['User-Agent'],
                        'Referer': 'https://vk.com/'
                    }
                    response2 = session.get(url, headers=simple_headers, timeout=60, stream=True)
                    if response2.status_code == 200:
                        total_size = int(response2.headers.get('content-length', 0))
                        
                        progress_bar = None
                        if file_type == 'video':
                            display_name = file_name[:50] + "..." if len(file_name) > 50 else file_name
                            progress_bar = tqdm(
                                total=total_size if total_size > 0 else None,
                                unit='B',
                                unit_scale=True,
                                unit_divisor=1024,
                                desc=f"{file_type.upper()}: {display_name}",
                                ascii=True,
                                ncols=100,
                                leave=False
                            )
                        
                        downloaded = 0
                        with open(save_path, 'wb') as file:
                            for chunk in response2.iter_content(chunk_size=8192):
                                if self.skip_controller.should_skip_current():
                                    if progress_bar:
                                        progress_bar.close()
                                    file.close()
                                    if os.path.exists(save_path):
                                        os.remove(save_path)
                                    
                                    with self.lock:
                                        self.skipped_count += 1
                                    
                                    tqdm.write(f"⏭️  Пропущен: {file_type}_{file_id}")
                                    return False
                                
                                if self.skip_controller.should_stop_all():
                                    if progress_bar:
                                        progress_bar.close()
                                    return False
                                
                                if chunk:
                                    file.write(chunk)
                                    downloaded += len(chunk)
                                    
                                    if progress_bar:
                                        progress_bar.update(len(chunk))
                        
                        if progress_bar:
                            progress_bar.close()
                        
                        with self.lock:
                            self.downloaded_count += 1
                            file_size = downloaded / (1024 * 1024)  # MB
                        
                        tqdm.write(f"✅ Скачано {self.downloaded_count}: {file_type}_{file_id} ({file_size:.2f} MB) - с базовыми заголовками")
                        return True
                    else:
                        tqdm.write(f"❌ Также не удалось с базовыми заголовками: статус {response2.status_code}")
                
                with self.lock:
                    self.failed_count += 1
                return False
        except Exception as e:
            tqdm.write(f"❌ Ошибка при скачивании {url}: {e}")
            with self.lock:
                self.failed_count += 1
            return False

    def get_highest_resolution_photo_url(self, sizes: List[Dict]) -> Optional[str]:
        """Возвращает URL с наивысшим разрешением для фото"""
        if not sizes:
            return None
        
        # Сортируем по размеру (площадь)
        highest_resolution = max(sizes, key=lambda x: x.get('height', 0) * x.get('width', 0))
        return highest_resolution.get('url')

    def get_best_video_url(self, files: Dict) -> Tuple[Optional[str], Optional[str]]:
        """Возвращает URL с лучшим качеством видео и его качество"""
        if not files:
            return None, None
        
        for quality in self.VIDEO_QUALITY_PRIORITY:
            if quality in files and files[quality]:
                return files[quality], quality
        
        # Если ни одно из приоритетных качеств не найдено, берем любое доступное
        for key, value in files.items():
            if key.startswith('mp4_') and value:
                return value, key
        
        return None, None

    def fetch_media_batch(self, start_from: Optional[str] = None) -> Tuple[Optional[List], Optional[str]]:
        """Получает один батч медиафайлов из API"""
        current_data = self.data.copy()
        if start_from:
            current_data['start_from'] = start_from
        
        # Устанавливаем тип медиа в зависимости от режима
        if self.mode == 'photo':
            current_data['media_type'] = 'photo'
        elif self.mode == 'video':
            current_data['media_type'] = 'video'
        # Для режима 'both' не указываем media_type, чтобы получить все типы
        elif self.mode == 'both' and 'media_type' in current_data:
            del current_data['media_type']
        
        try:
            response = requests.post(
                self.api_url, 
                params=self.params, 
                cookies=self.cookies, 
                headers=self.headers, 
                data=current_data,
                timeout=30
            )
            
            if response.status_code != 200:
                logger.error(f"API вернул статус {response.status_code}")
                return None, None
            
            response_json = response.json()
            
            # Проверяем на ошибки в ответе API
            if 'error' in response_json:
                logger.error(f"Ошибка API: {response_json['error']}")
                return None, None
            
            if 'response' not in response_json:
                logger.error("Нет ключа 'response' в ответе API")
                logger.debug(f"Ответ API: {json.dumps(response_json, indent=2)}")
                return None, None
            
            response_data = response_json['response']
            items = response_data.get('items', [])
            next_from = response_data.get('next_from')
            
            return items, next_from
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Ошибка запроса к API: {e}")
            return None, None
        except json.JSONDecodeError as e:
            logger.error(f"Ошибка парсинга JSON: {e}")
            return None, None
        except Exception as e:
            logger.error(f"Неожиданная ошибка при получении медиафайлов: {e}")
            return None, None

    def collect_all_media(self) -> int:
        """Собирает все медиафайлы и добавляет их в очередь скачивания"""
        logger.info(f"🔍 Начинаем сбор списка медиафайлов в режиме: {self.mode}")
        start_from = None
        total_files = 0
        
        while True:
            items, next_from = self.fetch_media_batch(start_from)
            
            if items is None:
                logger.error("❌ Не удалось получить данные из API")
                break
            
            if not items:
                logger.info("✅ Больше медиафайлов нет")
                break
            
            # Обрабатываем полученные медиафайлы
            for item in items:
                if 'attachment' not in item:
                    continue
                
                attachment = item['attachment']
                attachment_type = attachment.get('type')
                
                # Обработка фотографий
                if attachment_type == 'photo' and self.mode in ['photo', 'both']:
                    photo = attachment['photo']
                    photo_id = photo.get('id')
                    sizes = photo.get('sizes', [])
                    
                    if not photo_id or not sizes:
                        continue
                    
                    image_url = self.get_highest_resolution_photo_url(sizes)
                    if image_url:
                        image_name = f"photo_{photo_id}.jpg"
                        save_path = os.path.join(self.folder_path, 'photos', image_name)
                        
                        # Проверяем, не скачан ли файл уже
                        if not os.path.exists(save_path):
                            self.download_queue.put((image_url, save_path, photo_id, 'photo'))
                            total_files += 1
                        else:
                            logger.debug(f"Файл {image_name} уже существует, пропускаем")
                
                # Обработка видео
                elif attachment_type == 'video' and self.mode in ['video', 'both']:
                    video = attachment['video']
                    video_id = video.get('id')
                    files = video.get('files', {})
                    title = video.get('title', f"video_{video_id}")
                    
                    if not video_id or not files:
                        continue
                    
                    video_url, quality = self.get_best_video_url(files)
                    if video_url:
                        # Очищаем название от недопустимых символов
                        safe_title = re.sub(r'[<>:"/\\|?*]', '_', title)
                        if safe_title.endswith('.mp4'):
                            video_name = safe_title
                        else:
                            video_name = f"{safe_title}.mp4"
                        
                        # Добавляем ID и качество к имени файла для уникальности
                        video_name = f"{video_id}_{quality}_{video_name}"
                        save_path = os.path.join(self.folder_path, 'videos', video_name)
                        
                        # Проверяем, не скачан ли файл уже
                        if not os.path.exists(save_path):
                            self.download_queue.put((video_url, save_path, video_id, 'video'))
                            total_files += 1
                        else:
                            logger.debug(f"Файл {video_name} уже существует, пропускаем")
            
            logger.info(f"📊 Обработано {len(items)} элементов, в очереди {total_files} медиафайлов")
            
            # Переходим к следующей странице
            if next_from:
                start_from = next_from
                time.sleep(1)  # Пауза между запросами к API
            else:
                logger.info("✅ Достигнут конец списка медиафайлов")
                break
        
        logger.info(f"📋 Всего найдено {total_files} новых медиафайлов для скачивания")
        return total_files

    def download_worker(self):
        """Рабочий поток для скачивания медиафайлов"""
        while True:
            try:
                item = self.download_queue.get(timeout=1)
                if item is None:  # Сигнал завершения
                    break
                
                # Проверяем нужно ли остановить все скачивание
                if self.skip_controller.should_stop_all():
                    self.download_queue.task_done()
                    break
                
                url, save_path, file_id, file_type = item
                self.download_file(url, save_path, file_id, file_type)
                self.download_queue.task_done()
                
            except:
                break

    def download_all_media(self):
        """Многопоточное скачивание всех медиафайлов"""
        # Сначала собираем все медиафайлы
        total_files = self.collect_all_media()
        
        if total_files == 0:
            logger.info("Нет медиафайлов для скачивания")
            return
        
        logger.info(f"Начинаем многопоточное скачивание {total_files} медиафайлов...")
        logger.info(f"Используем {self.max_workers} потоков")
        
        # Запускаем контроллер пропуска файлов
        if self.mode in ['video', 'both']:
            self.skip_controller.start_input_listener()
        
        # Создаем и запускаем рабочие потоки
        threads = []
        for i in range(min(self.max_workers, total_files)):
            thread = threading.Thread(target=self.download_worker)
            thread.daemon = True
            thread.start()
            threads.append(thread)
        
        try:
            # Ждем завершения всех задач
            self.download_queue.join()
        except KeyboardInterrupt:
            logger.info("Прервано пользователем")
            self.skip_controller.skip_all = True
        
        # Останавливаем потоки
        for _ in threads:
            self.download_queue.put(None)
        
        for thread in threads:
            thread.join()
        
        # Останавливаем контроллер
        self.skip_controller.stop()
        
        # Показываем финальную статистику
        print("\n" + "="*60)
        print("📊 СТАТИСТИКА СКАЧИВАНИЯ")
        print("="*60)
        print(f"✅ Успешно скачано: {self.downloaded_count} файлов")
        print(f"⏭️  Пропущено: {self.skipped_count} файлов")
        print(f"❌ Ошибок: {self.failed_count} файлов")
        print(f"📁 Всего обработано: {self.downloaded_count + self.skipped_count + self.failed_count} из {total_files}")
        
        if self.downloaded_count > 0:
            success_rate = (self.downloaded_count / total_files) * 100
            print(f"📈 Успешность: {success_rate:.1f}%")
        
        print("="*60)
        logger.info(f"Скачивание завершено! Всего скачано: {self.downloaded_count} медиафайлов")


def find_curl_file() -> Optional[str]:
    """Находит первый txt файл рядом со скриптом"""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    txt_files = glob.glob(os.path.join(script_dir, "*.txt"))
    
    if txt_files:
        return txt_files[0]
    return None


def get_user_choice(config: Dict) -> Tuple[str, int, Optional[str]]:
    """Интерактивный выбор режима и настроек"""
    print("\n" + "="*60)
    print("🎬 VK Media Downloader")
    print("="*60)
    
    # Показываем информацию о найденном peer_id
    current_peer_id = None
    if 'data' in config and 'peer_id' in config['data']:
        current_peer_id = config['data']['peer_id']
        print(f"\n📱 В запросе найден диалог: peer_id={current_peer_id}")
        print("ℹ️  Peer ID - это идентификатор диалога:")
        print("   • Положительное число = личный диалог с пользователем")
        print("   • 2000000XXX = групповой чат")
        print("   • Отрицательное число = диалог с сообществом")
        
        choice = input(f"\nИспользовать диалог {current_peer_id} из запроса? (y/n): ").strip().lower()
        if choice not in ['y', 'yes', 'да', 'д']:
            while True:
                try:
                    new_peer_id = input("\nВведите peer_id диалога для скачивания: ").strip()
                    if new_peer_id:
                        current_peer_id = new_peer_id
                        break
                    else:
                        print("❌ Пожалуйста, введите корректный peer_id.")
                except:
                    print("❌ Пожалуйста, введите корректный peer_id.")
    
    # Выбор режима
    print("\n📋 Выберите режим скачивания:")
    print("1. Только фото")
    print("2. Только видео") 
    print("3. Фото и видео (оба типа)")
    
    while True:
        choice = input("\nВведите номер (1-3): ").strip()
        if choice == "1":
            mode = "photo"
            break
        elif choice == "2":
            mode = "video"
            break
        elif choice == "3":
            mode = "both"
            break
        else:
            print("❌ Неверный выбор. Пожалуйста, введите 1, 2 или 3.")
    
    # Выбор количества потоков
    print(f"\n⚙️  Настройка многопоточности для режима '{mode}':")
    print()
    print("ℹ️  Воркеры (потоки) - это параллельные процессы скачивания файлов.")
    print("   Больше потоков = быстрее скачивание, но больше нагрузки на сервер.")
    print("   Рекомендуется: 3-8 потоков для стабильной работы.")
    
    if mode == "both":
        print("   ⚠️  В режиме 'оба типа' потоки удваиваются:")
        print("      Например: 5 потоков = 5 для фото + 5 для видео = 10 общих потоков")
    
    while True:
        try:
            workers = int(input(f"\nВведите количество потоков (1-15): ").strip())
            if 1 <= workers <= 15:
                break
            else:
                print("❌ Пожалуйста, введите число от 1 до 15.")
        except ValueError:
            print("❌ Пожалуйста, введите корректное число.")
    
    # Для режима "both" удваиваем потоки
    actual_workers = workers * 2 if mode == "both" else workers
    
    print(f"\n✅ Выбран режим: {mode}")
    print(f"✅ Диалог для скачивания: {current_peer_id}")
    print(f"✅ Потоков для скачивания: {workers}")
    if mode == "both":
        print(f"✅ Общее количество потоков: {actual_workers} ({workers} фото + {workers} видео)")
    
    return mode, workers, current_peer_id


def main():
    print("🔍 Поиск curl запроса...")
    
    # Ищем txt файл с curl запросом
    curl_file = find_curl_file()
    if not curl_file:
        print("❌ Не найден txt файл с curl запросом рядом со скриптом!")
        print("📝 Создайте txt файл и вставьте в него curl команду из браузера.")
        input("Нажмите Enter для выхода...")
        return
    
    print(f"✅ Найден файл: {os.path.basename(curl_file)}")
    
    # Читаем и парсим curl команду
    try:
        with open(curl_file, 'r', encoding='utf-8') as f:
            curl_command = f.read().strip()
        
        print("⚙️  Парсим curl команду...")
        config = CurlParser.parse_curl_command(curl_command)
        
        if not config['url']:
            print("❌ Не удалось распарсить curl команду!")
            input("Нажмите Enter для выхода...")
            return
        
        # Сохраняем конфиг
        CurlParser.save_config_to_file(config)
        print("✅ Конфигурация создана")
        
    except Exception as e:
        print(f"❌ Ошибка при чтении curl файла: {e}")
        input("Нажмите Enter для выхода...")
        return
    
    # Получаем выбор пользователя
    mode, workers, peer_id = get_user_choice(config)
    
    # Обновляем peer_id в конфиге если нужно
    if peer_id:
        config['data']['peer_id'] = peer_id
    
    # Удаляем start_from если есть - начинаем скачивание с начала
    if 'start_from' in config['data']:
        del config['data']['start_from']
    
    # Настраиваем папку для загрузок с учетом peer_id
    folder_path = f'./downloaded_media/peer_{peer_id}' if peer_id else './downloaded_media'
    
    print(f"\n📁 Файлы будут сохранены в: {os.path.abspath(folder_path)}")
    
    # Создаем и запускаем загрузчик
    try:
        downloader = VKMediaDownloader(
            cookies=config.get('cookies', {}),
            headers=config.get('headers', {}),
            params=config.get('params', {}),
            data=config.get('data', {}),
            folder_path=folder_path,
            max_workers=workers,
            mode=mode
        )
        
        print("\n🚀 Запуск скачивания...")
        downloader.download_all_media()
        
    except KeyboardInterrupt:
        print("\n⏹️  Скачивание прервано пользователем")
    except Exception as e:
        print(f"\n❌ Ошибка при скачивании: {e}")
    
    input("\nНажмите Enter для выхода...")


if __name__ == "__main__":
    main()