import os
import json
import logging
import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set, Tuple
import sqlite3
from enum import Enum
import requests
from bs4 import BeautifulSoup
import hashlib
import re
import threading
import time
from dataclasses import dataclass
from dotenv import load_dotenv
from telegram import Update, Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler,
    ContextTypes, MessageHandler, filters
)

# Загружаем переменные окружения
load_dotenv()

# Конфигурация
CONFIG = {
    'telegram_token': os.getenv('TELEGRAM_BOT_TOKEN'),
    'aitunnel_api_key': os.getenv('AITUNNEL_API_KEY'),
    'aitunnel_api_url': os.getenv('AITUNNEL_API_URL', 'https://api.aitunnel.ru/v1/chat/completions'),
    'database_file': 'smart_monitoring_bot.db',
    'check_interval': 60,  # 1 минута для тестирования
    'max_urls_per_user': 5,
    'default_url': 'https://bolshayastrana.com/blog',
}


class NotificationPriority(Enum):
    CRITICAL = "🔴 КРИТИЧЕСКИЙ"
    HIGH = "🟠 ВЫСОКИЙ"
    MEDIUM = "🟡 СРЕДНИЙ"
    LOW = "🟢 НИЗКИЙ"
    INFO = "🔵 ИНФО"


class UserReaction(Enum):
    LIKE = "like"
    DISLIKE = "dislike"
    IGNORE = "ignore"


@dataclass
class UserProfile:
    user_id: int
    interests: List[str]
    preferred_categories: List[str]
    reaction_history: List[Dict]
    notification_threshold: float = 0.5
    learning_rate: float = 0.1


# ===== БАЗА ДАННЫХ =====

class Database:
    def __init__(self, db_file: str):
        self.db_file = db_file
        self.init_database()

    def init_database(self):
        """Инициализирует таблицы базы данных"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()

            # Пользователи и подписки
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    subscribed INTEGER DEFAULT 1,
                    notification_level TEXT DEFAULT 'all',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')

            # Мониторинг URL
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS monitored_urls (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    url TEXT,
                    name TEXT,
                    last_hash TEXT,
                    last_check TIMESTAMP,
                    change_count INTEGER DEFAULT 0,
                    is_active INTEGER DEFAULT 1,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            ''')

            # История изменений
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS change_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url_id INTEGER,
                    change_type TEXT,
                    priority TEXT,
                    description TEXT,
                    change_size INTEGER,
                    importance_score REAL,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (url_id) REFERENCES monitored_urls (id)
                )
            ''')

            # Профили пользователей с ИИ настройками
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS user_profiles (
                    user_id INTEGER PRIMARY KEY,
                    interests TEXT,
                    preferred_categories TEXT,
                    notification_threshold REAL DEFAULT 0.5,
                    learning_rate REAL DEFAULT 0.1,
                    total_notifications INTEGER DEFAULT 0,
                    liked_notifications INTEGER DEFAULT 0,
                    disliked_notifications INTEGER DEFAULT 0,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            ''')

            # Реакции пользователей на уведомления
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS user_reactions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    notification_id INTEGER,
                    reaction TEXT,
                    reason TEXT,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            ''')

            conn.commit()

    def add_user(self, user_id: int, username: str, first_name: str, last_name: str = ""):
        """Добавляет пользователя в базу и автоматически подписывает"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO users (user_id, username, first_name, last_name, last_active, subscribed)
                VALUES (?, ?, ?, ?, ?, 1)
            ''', (user_id, username, first_name, last_name, datetime.now()))

            # Создаем профиль пользователя если не существует
            cursor.execute('''
                INSERT OR IGNORE INTO user_profiles (user_id, interests, preferred_categories)
                VALUES (?, ?, ?)
            ''', (user_id, '["technology", "news", "blogging"]', '["content_updates", "new_articles"]'))

            conn.commit()
            print(f"✅ Пользователь {user_id} добавлен и автоматически подписан")

    def subscribe_user(self, user_id: int) -> bool:
        """Подписывает пользователя на уведомления"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE users SET subscribed = 1, last_active = ?
                WHERE user_id = ?
            ''', (datetime.now(), user_id))
            conn.commit()
            success = cursor.rowcount > 0
            if success:
                print(f"✅ Пользователь {user_id} подписан на уведомления")
            return success

    def unsubscribe_user(self, user_id: int) -> bool:
        """Отписывает пользователя от уведомлений"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE users SET subscribed = 0, last_active = ?
                WHERE user_id = ?
            ''', (datetime.now(), user_id))
            conn.commit()
            success = cursor.rowcount > 0
            if success:
                print(f"🔕 Пользователь {user_id} отписан от уведомлений")
            return success

    def is_subscribed(self, user_id: int) -> bool:
        """Проверяет подписку пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT subscribed FROM users WHERE user_id = ?', (user_id,))
            result = cursor.fetchone()
            return result and result[0] == 1

    def add_monitored_url(self, user_id: int, url: str, name: str = "") -> bool:
        """Добавляет URL для мониторинга"""
        # Проверяем лимит URL
        if self.get_user_urls_count(user_id) >= CONFIG['max_urls_per_user']:
            return False

        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO monitored_urls (user_id, url, name, last_check, is_active)
                VALUES (?, ?, ?, ?, 1)
            ''', (user_id, url, name or url, datetime.now()))
            conn.commit()
            print(f"✅ URL {url} добавлен для пользователя {user_id}")
            return True

    def get_user_urls(self, user_id: int) -> List[Dict]:
        """Возвращает список URL пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT id, url, name, last_check, change_count, is_active 
                FROM monitored_urls 
                WHERE user_id = ? AND is_active = 1
            ''', (user_id,))
            return [dict(zip(['id', 'url', 'name', 'last_check', 'change_count', 'is_active'], row))
                    for row in cursor.fetchall()]

    def get_user_urls_count(self, user_id: int) -> int:
        """Возвращает количество URL пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT COUNT(*) FROM monitored_urls WHERE user_id = ? AND is_active = 1', (user_id,))
            return cursor.fetchone()[0]

    def get_all_monitored_urls(self) -> List[Dict]:
        """Возвращает все активные URL для мониторинга"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT m.id, m.user_id, m.url, m.name, m.last_hash, u.username
                FROM monitored_urls m
                JOIN users u ON m.user_id = u.user_id
                WHERE m.is_active = 1 AND u.subscribed = 1
            ''')
            return [dict(zip(['id', 'user_id', 'url', 'name', 'last_hash', 'username'], row))
                    for row in cursor.fetchall()]

    def update_url_hash(self, url_id: int, new_hash: str):
        """Обновляет хеш URL"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE monitored_urls 
                SET last_hash = ?, last_check = ?, change_count = change_count + 1
                WHERE id = ?
            ''', (new_hash, datetime.now(), url_id))
            conn.commit()

    def add_change_history(self, url_id: int, change_type: str, priority: str, description: str, change_size: int):
        """Добавляет запись в историю изменений"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO change_history (url_id, change_type, priority, description, change_size)
                VALUES (?, ?, ?, ?, ?)
            ''', (url_id, change_type, priority, description, change_size))
            conn.commit()

    def get_subscribed_users(self) -> List[int]:
        """Возвращает список ID подписанных пользователей"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT user_id FROM users WHERE subscribed = 1')
            return [row[0] for row in cursor.fetchall()]

    def get_user_profile(self, user_id: int) -> Optional[UserProfile]:
        """Получает профиль пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT interests, preferred_categories, notification_threshold, learning_rate,
                       total_notifications, liked_notifications, disliked_notifications
                FROM user_profiles WHERE user_id = ?
            ''', (user_id,))

            result = cursor.fetchone()
            if result:
                return UserProfile(
                    user_id=user_id,
                    interests=json.loads(result[0]),
                    preferred_categories=json.loads(result[1]),
                    notification_threshold=result[2],
                    learning_rate=result[3],
                    reaction_history=[]
                )
            return None

    def update_user_profile(self, user_profile: UserProfile):
        """Обновляет профиль пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE user_profiles 
                SET interests = ?, preferred_categories = ?, notification_threshold = ?,
                    learning_rate = ?, last_updated = ?
                WHERE user_id = ?
            ''', (
                json.dumps(user_profile.interests),
                json.dumps(user_profile.preferred_categories),
                user_profile.notification_threshold,
                user_profile.learning_rate,
                datetime.now(),
                user_profile.user_id
            ))
            conn.commit()

    def record_user_reaction(self, user_id: int, notification_data: Dict, reaction: UserReaction, reason: str = ""):
        """Записывает реакцию пользователя на уведомление"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()

            # Записываем реакцию
            cursor.execute('''
                INSERT INTO user_reactions (user_id, notification_id, reaction, reason)
                VALUES (?, ?, ?, ?)
            ''', (user_id, notification_data.get('id'), reaction.value, reason))

            # Обновляем статистику профиля
            if reaction == UserReaction.LIKE:
                cursor.execute('''
                    UPDATE user_profiles 
                    SET liked_notifications = liked_notifications + 1,
                        total_notifications = total_notifications + 1
                    WHERE user_id = ?
                ''', (user_id,))
            elif reaction == UserReaction.DISLIKE:
                cursor.execute('''
                    UPDATE user_profiles 
                    SET disliked_notifications = disliked_notifications + 1,
                        total_notifications = total_notifications + 1
                    WHERE user_id = ?
                ''', (user_id,))

            conn.commit()

    def get_user_reaction_stats(self, user_id: int) -> Dict:
        """Получает статистику реакций пользователя"""
        with sqlite3.connect(self.db_file) as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT total_notifications, liked_notifications, disliked_notifications
                FROM user_profiles WHERE user_id = ?
            ''', (user_id,))

            result = cursor.fetchone()
            if result:
                total, liked, disliked = result
                return {
                    'total': total,
                    'liked': liked,
                    'disliked': disliked,
                    'satisfaction_rate': liked / total if total > 0 else 0
                }
            return {'total': 0, 'liked': 0, 'disliked': 0, 'satisfaction_rate': 0}

    def initialize_default_monitoring(self, user_id: int):
        """Инициализирует мониторинг сайта по умолчанию для пользователя"""
        try:
            # Добавляем сайт по умолчанию если его нет
            urls = self.get_user_urls(user_id)
            if not urls:
                self.add_monitored_url(
                    user_id,
                    CONFIG['default_url'],
                    "Блог Большая Страна - Путешествия"
                )
                print(f"✅ Добавлен сайт по умолчанию для пользователя {user_id}: {CONFIG['default_url']}")
            else:
                print(f"✅ Сайт уже добавлен для пользователя {user_id}: {urls[0]['url']}")

        except Exception as e:
            print(f"❌ Ошибка инициализации мониторинга для пользователя {user_id}: {e}")


# ===== СИСТЕМА МОНИТОРИНГА САЙТОВ =====

class WebsiteMonitor:
    def __init__(self, database: Database):
        self.db = database
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        })

    def clean_content(self, html: str) -> str:
        """Очищает HTML контент"""
        try:
            soup = BeautifulSoup(html, 'html.parser')
            for element in soup(['script', 'style', 'meta', 'link', 'nav', 'header', 'footer']):
                element.decompose()

            unwanted_classes = ['ad', 'ads', 'advertisement', 'counter', 'analytics']
            for class_name in unwanted_classes:
                for element in soup.find_all(class_=re.compile(class_name, re.I)):
                    element.decompose()

            text = soup.get_text(strip=True, separator=' ')
            return re.sub(r'\s+', ' ', text).strip()
        except Exception as e:
            print(f"Ошибка очистки контента: {e}")
            return html

    def get_content_hash(self, content: str) -> str:
        return hashlib.sha256(content.encode('utf-8')).hexdigest()

    def check_url(self, url_data: Dict) -> Optional[Dict]:
        """Проверяет URL на изменения"""
        try:
            print(f"🔍 Проверка сайта: {url_data['url']}")
            response = self.session.get(url_data['url'], timeout=15)
            response.raise_for_status()
            response.encoding = 'utf-8'

            current_html = response.text
            current_content = self.clean_content(current_html)
            current_hash = self.get_content_hash(current_content)

            print(f"📊 Размер контента: {len(current_content)} символов")
            print(f"🔢 Текущий хеш: {current_hash[:16]}...")
            print(f"📝 Предыдущий хеш: {url_data['last_hash'][:16] if url_data['last_hash'] else 'Нет'}...")

            # Если это первая проверка, просто сохраняем хеш
            if not url_data['last_hash']:
                print("✅ Первая проверка сайта, сохраняем хеш")
                self.db.update_url_hash(url_data['id'], current_hash)
                return None

            # Сравниваем с предыдущим хешом
            if url_data['last_hash'] != current_hash:
                print("🎯 ОБНАРУЖЕНЫ ИЗМЕНЕНИЯ!")
                change_size = len(current_content)
                return {
                    'url_id': url_data['id'],
                    'user_id': url_data['user_id'],
                    'url': url_data['url'],
                    'name': url_data['name'],
                    'old_hash': url_data['last_hash'],
                    'new_hash': current_hash,
                    'change_size': change_size,
                    'content_sample': current_content[:1000]
                }
            else:
                print("✅ Изменений нет")

            return None

        except Exception as e:
            print(f"❌ Ошибка проверки {url_data['url']}: {e}")
            return None

    def analyze_change(self, change_data: Dict) -> Dict:
        """Анализирует обнаруженные изменения"""
        change_size = change_data['change_size']

        if change_size > 500:
            priority = "high"
            change_type = "major_update"
        elif change_size > 100:
            priority = "medium"
            change_type = "content_update"
        else:
            priority = "low"
            change_type = "minor_update"

        return {
            'priority': priority,
            'change_type': change_type,
            'description': f"Изменения размером {change_size} символов",
            'change_size': change_size
        }


# ===== ИИ СИСТЕМА ФИЛЬТРАЦИИ И ПЕРСОНАЛИЗАЦИИ =====

class AINotificationSystem:
    def __init__(self, api_url: str, api_key: str):
        self.api_url = api_url
        self.api_key = api_key
        self.session = requests.Session()
        if api_key:
            self.session.headers.update({
                'Authorization': f'Bearer {api_key}',
                'Content-Type': 'application/json'
            })

    def analyze_change_importance(self, change_data: Dict, user_profile: UserProfile) -> Dict:
        """Анализирует важность изменения для конкретного пользователя"""

        # Упрощенный анализ без API для тестирования
        change_size = change_data.get('change_size', 0)

        if change_size > 1000:
            score = 0.9
            should_notify = True
            priority = "high"
            title = "🔔 КРУПНОЕ ОБНОВЛЕНИЕ НА САЙТЕ"
            message = "Обнаружены значительные изменения на отслеживаемом сайте. Возможно добавлен новый контент или статьи."
        elif change_size > 500:
            score = 0.7
            should_notify = True
            priority = "medium"
            title = "📝 ОБНОВЛЕНИЕ КОНТЕНТА"
            message = "На сайте обнаружены заметные изменения в содержании."
        elif change_size > 100:
            score = 0.5
            should_notify = True
            priority = "medium"
            title = "📄 ИЗМЕНЕНИЯ НА СТРАНИЦЕ"
            message = "Зафиксированы изменения на отслеживаемой странице."
        else:
            score = 0.3
            should_notify = False
            priority = "low"
            title = "⚡ НЕЗНАЧИТЕЛЬНЫЕ ИЗМЕНЕНИЯ"
            message = "Обнаружены мелкие правки на сайте."

        return {
            "importance_score": score,
            "should_notify": should_notify,
            "personalized_title": title,
            "personalized_message": message,
            "reasoning": f"Изменения размером {change_size} символов",
            "recommended_priority": priority
        }

    def generate_personalized_notification(self, change_data: Dict, importance_analysis: Dict,
                                           user_profile: UserProfile) -> Dict:
        """Генерирует персонализированное уведомление"""

        return {
            "title": importance_analysis['personalized_title'],
            "message": importance_analysis['personalized_message'],
            "action_items": ["Проверить изменения", "Оценить уведомление"],
            "personal_note": "Система мониторинга обнаружила изменения на отслеживаемом сайте"
        }


# ===== СИСТЕМА УМНЫХ УВЕДОМЛЕНИЙ =====

class SmartNotificationManager:
    def __init__(self, database: Database, ai_system: AINotificationSystem, website_monitor: WebsiteMonitor):
        self.db = database
        self.ai = ai_system
        self.website_monitor = website_monitor
        self.pending_notifications = {}  # user_id -> list of notifications

    async def process_change(self, change_data: Dict, user_id: int):
        """Обрабатывает изменение и решает, отправлять ли уведомление"""
        user_profile = self.db.get_user_profile(user_id)
        if not user_profile:
            print(f"❌ Профиль пользователя {user_id} не найден")
            return

        # Анализируем важность изменения
        importance_analysis = self.ai.analyze_change_importance(change_data, user_profile)

        # Проверяем порог важности
        if (importance_analysis['should_notify'] and
                importance_analysis['importance_score'] >= user_profile.notification_threshold):

            # Генерируем персонализированное уведомление
            personalized_notification = self.ai.generate_personalized_notification(
                change_data, importance_analysis, user_profile
            )

            # Добавляем метаданные
            notification_data = {
                **change_data,
                **importance_analysis,
                **personalized_notification,
                'timestamp': datetime.now().isoformat(),
                'user_id': user_id
            }

            # Добавляем в очередь уведомлений
            if user_id not in self.pending_notifications:
                self.pending_notifications[user_id] = []
            self.pending_notifications[user_id].append(notification_data)

            print(f"✅ Уведомление добавлено в очередь для пользователя {user_id}")

    async def send_batch_notifications(self, bot):
        """Отправляет накопленные уведомления всем пользователям"""
        try:
            subscribed_users = self.db.get_subscribed_users()
            print(f"📤 Отправка уведомлений для {len(subscribed_users)} подписанных пользователей")

            for user_id in subscribed_users:
                if user_id in self.pending_notifications and self.pending_notifications[user_id]:
                    notifications = self.pending_notifications[user_id]
                    print(f"📨 Отправка {len(notifications)} уведомлений пользователю {user_id}")

                    for notification in notifications:
                        await self._send_single_notification(bot, user_id, notification)

                    # Очищаем очередь
                    self.pending_notifications[user_id] = []

        except Exception as e:
            print(f"❌ Ошибка отправки batch уведомлений: {e}")

    async def _send_single_notification(self, bot, user_id: int, notification: Dict):
        """Отправляет одиночное уведомление"""
        try:
            keyboard = [
                [
                    InlineKeyboardButton("👍 Полезно", callback_data=f"like_{notification.get('url_id', 'unknown')}"),
                    InlineKeyboardButton("👎 Не важно", callback_data=f"dislike_{notification.get('url_id', 'unknown')}")
                ]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)

            message_text = f"""
{notification['title']}

{notification['message']}

📊 Размер изменений: {notification.get('change_size', 0)} символов
🔗 Сайт: {notification.get('name', 'Неизвестно')}
⏰ Время обнаружения: {datetime.now().strftime('%d.%m.%Y %H:%M')}

💡 {notification['personal_note']}
            """

            await bot.send_message(
                chat_id=user_id,
                text=message_text,
                reply_markup=reply_markup,
                disable_web_page_preview=True
            )

            print(f"✅ Уведомление отправлено пользователю {user_id}")

        except Exception as e:
            print(f"❌ Ошибка отправки уведомления пользователю {user_id}: {e}")

    def update_user_preferences_based_on_feedback(self, user_id: int, reaction: UserReaction, notification_data: Dict):
        """Обновляет предпочтения пользователя на основе feedback"""
        user_profile = self.db.get_user_profile(user_id)
        if not user_profile:
            return

        # Записываем реакцию
        self.db.record_user_reaction(user_id, notification_data, reaction)

        # Анализируем поведение для адаптации
        reaction_stats = self.db.get_user_reaction_stats(user_id)

        if reaction_stats['total'] >= 5:  # Достаточно данных для анализа
            # Обновляем порог уведомлений на основе satisfaction rate
            satisfaction_rate = reaction_stats['satisfaction_rate']
            if satisfaction_rate < 0.3:  # Низкая удовлетворенность
                user_profile.notification_threshold = min(0.8, user_profile.notification_threshold + 0.1)
            elif satisfaction_rate > 0.7:  # Высокая удовлетворенность
                user_profile.notification_threshold = max(0.3, user_profile.notification_threshold - 0.1)

            self.db.update_user_profile(user_profile)
            print(f"✅ Профиль пользователя {user_id} обновлен на основе feedback")

    def check_all_urls(self):
        """Проверяет все URL на изменения"""
        try:
            urls_to_monitor = self.db.get_all_monitored_urls()
            print(f"🔍 Проверка {len(urls_to_monitor)} сайтов для подписанных пользователей...")

            changes_found = 0
            for url_data in urls_to_monitor:
                change = self.website_monitor.check_url(url_data)

                if change:
                    changes_found += 1
                    print(f"🎯 Обнаружены изменения на {url_data['url']} для пользователя {url_data['user_id']}")

                    # Анализируем изменения
                    change_analysis = self.website_monitor.analyze_change(change)

                    # Сохраняем в историю
                    self.db.add_change_history(
                        url_data['id'],
                        change_analysis['change_type'],
                        change_analysis['priority'],
                        change_analysis['description'],
                        change_analysis['change_size']
                    )

                    # Обновляем хеш
                    self.db.update_url_hash(url_data['id'], change['new_hash'])

                    # Обрабатываем изменение для уведомления
                    asyncio.create_task(self.process_change(change, url_data['user_id']))

            print(f"📊 Проверка завершена. Найдено изменений: {changes_found}")

        except Exception as e:
            print(f"💥 Ошибка при проверке URL: {e}")


# ===== ИНТЕГРАЦИЯ С TELEGRAM BOT =====

class SmartMonitoringBot:
    def __init__(self, token: str, database: Database, notification_manager: SmartNotificationManager):
        self.token = token
        self.db = database
        self.notification_manager = notification_manager
        self.application = Application.builder().token(token).build()
        self.bot = self.application.bot
        self.setup_handlers()

    def setup_handlers(self):
        """Настраивает обработчики команд и callback'ов"""
        self.application.add_handler(CommandHandler("start", self.start_command))
        self.application.add_handler(CommandHandler("subscribe", self.subscribe_command))
        self.application.add_handler(CommandHandler("unsubscribe", self.unsubscribe_command))
        self.application.add_handler(CommandHandler("status", self.status_command))
        self.application.add_handler(CommandHandler("monitor", self.monitor_command))
        self.application.add_handler(CommandHandler("list", self.list_command))
        self.application.add_handler(CommandHandler("preferences", self.preferences_command))
        self.application.add_handler(CommandHandler("feedback", self.feedback_command))
        self.application.add_handler(CommandHandler("test_notification", self.test_notification_command))
        self.application.add_handler(CommandHandler("help", self.help_command))

        # Обработчики реакций на уведомления
        self.application.add_handler(CallbackQueryHandler(self.handle_reaction, pattern="^(like|dislike)"))

    async def start_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /start"""
        user = update.effective_user
        self.db.add_user(user.id, user.username, user.first_name, user.last_name or "")

        # Автоматически инициализируем мониторинг для пользователя
        self.db.initialize_default_monitoring(user.id)

        welcome_text = f"""
🤖 УМНАЯ СИСТЕМА МОНИТОРИНГА С ИИ

Привет, {user.first_name}! 

✅ Вы автоматически подписаны на уведомления!
✅ Добавлен сайт для мониторинга: {CONFIG['default_url']}

Система уже начала отслеживать изменения и будет присылать вам умные уведомления.

📊 **Проверьте статус:** /status
🔧 **Тестовое уведомление:** /test_notification
📋 **Список сайтов:** /list

💡 Система проверяет сайты каждую минуту и присылает только важные обновления!
        """

        await update.message.reply_text(welcome_text)

    async def test_notification_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Отправляет тестовое уведомление"""
        user = update.effective_user

        # Создаем тестовые данные изменения
        test_change = {
            'url_id': 1,
            'user_id': user.id,
            'url': CONFIG['default_url'],
            'name': 'Блог Большая Страна - ТЕСТ',
            'change_size': 1500,
            'content_sample': 'Тестовое изменение для проверки системы уведомлений'
        }

        # Обрабатываем тестовое изменение
        await self.notification_manager.process_change(test_change, user.id)

        # Немедленно отправляем уведомления
        await self.notification_manager.send_batch_notifications(self.bot)

        await update.message.reply_text("✅ Тестовое уведомление отправлено! Проверьте, получили ли вы его.")

    async def subscribe_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /subscribe"""
        user = update.effective_user

        if self.db.subscribe_user(user.id):
            await update.message.reply_text(
                "✅ Вы успешно подписались на умные уведомления!\n\n"
                "Теперь вы будете получать уведомления об изменениях на всех отслеживаемых сайтах."
            )
        else:
            await update.message.reply_text("❌ Произошла ошибка при подписке.")

    async def unsubscribe_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /unsubscribe"""
        user = update.effective_user

        if self.db.unsubscribe_user(user.id):
            await update.message.reply_text(
                "🔕 Вы отписались от уведомлений.\n\n"
                "Вы больше не будете получать уведомления об изменениях. "
                "Чтобы снова подписаться, используйте /subscribe"
            )
        else:
            await update.message.reply_text("❌ Произошла ошибка при отписке.")

    async def status_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /status"""
        user = update.effective_user
        urls = self.db.get_user_urls(user.id)
        is_subscribed = self.db.is_subscribed(user.id)
        reaction_stats = self.db.get_user_reaction_stats(user.id)

        status_text = f"""
📊 **СТАТУС ВАШЕГО МОНИТОРИНГА**

🔔 Уведомления: {"✅ ВКЛ" if is_subscribed else "❌ ВЫКЛ"}
🌐 Отслеживаемых сайтов: {len(urls)}/{CONFIG['max_urls_per_user']}
🎯 Удовлетворенность уведомлениями: {reaction_stats['satisfaction_rate']:.0%}

📋 **Ваши сайты:**
"""

        if urls:
            for url in urls:
                last_check = datetime.fromisoformat(url['last_check']).strftime('%d.%m.%Y %H:%M')
                status_text += f"\n• {url['name']}\n  └─ Изменений: {url['change_count']}\n  └─ Последняя проверка: {last_check}"
        else:
            status_text += "\n❌ Нет отслеживаемых сайтов\nИспользуйте /monitor [url] чтобы добавить сайт"

        status_text += f"\n\n💡 Используйте /test_notification для проверки системы уведомлений"

        await update.message.reply_text(status_text)

    async def monitor_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /monitor"""
        user = update.effective_user

        if not context.args:
            await update.message.reply_text(
                "❌ Укажите URL для мониторинга\n\n"
                "Пример:\n"
                "/monitor https://example.com\n"
                "/monitor https://news-site.com \"Мой новостной сайт\""
            )
            return

        url = context.args[0]
        name = context.args[1] if len(context.args) > 1 else ""

        # Простая валидация URL
        if not url.startswith(('http://', 'https://')):
            url = 'https://' + url

        if self.db.add_monitored_url(user.id, url, name):
            await update.message.reply_text(
                f"✅ Сайт добавлен в умный мониторинг!\n\n"
                f"🌐 URL: {url}\n"
                f"📝 Название: {name or url}\n\n"
                f"Теперь ИИ будет анализировать изменения на этом сайте и "
                f"присылать вам только релевантные уведомления."
            )
        else:
            await update.message.reply_text(
                f"❌ Не удалось добавить сайт. "
                f"Возможно, достигнут лимит ({CONFIG['max_urls_per_user']} сайтов на пользователя)."
            )

    async def list_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /list"""
        user = update.effective_user
        urls = self.db.get_user_urls(user.id)

        if not urls:
            await update.message.reply_text(
                "📭 У вас нет отслеживаемых сайтов.\n\n"
                "Добавьте сайты с помощью команды /monitor [url]"
            )
            return

        list_text = "📋 **Ваши отслеживаемые сайты:**\n\n"

        for i, url in enumerate(urls, 1):
            last_check = datetime.fromisoformat(url['last_check']).strftime('%d.%m.%Y %H:%M')
            list_text += f"{i}. **{url['name']}**\n"
            list_text += f"   └─ {url['url']}\n"
            list_text += f"   └─ Изменений: {url['change_count']}\n"
            list_text += f"   └─ Последняя проверка: {last_check}\n\n"

        await update.message.reply_text(list_text)

    async def preferences_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Показывает настройки и статистику пользователя"""
        user = update.effective_user
        user_profile = self.db.get_user_profile(user.id)
        reaction_stats = self.db.get_user_reaction_stats(user.id)

        if not user_profile:
            await update.message.reply_text("❌ Профиль не найден. Используйте /start для инициализации.")
            return

        preferences_text = f"""
⚙️ **ТВОИ НАСТРОЙКИ И СТАТИСТИКА**

📊 **Статистика уведомлений:**
• Всего уведомлений: {reaction_stats['total']}
• Понравилось: {reaction_stats['liked']}
• Не понравилось: {reaction_stats['disliked']}
• Удовлетворенность: {reaction_stats['satisfaction_rate']:.0%}

🎯 **Текущие настройки:**
• Порог важности: {user_profile.notification_threshold:.1f}/1.0
• Интересы: {', '.join(user_profile.interests) if user_profile.interests else 'еще не определены'}
• Предпочтения: {', '.join(user_profile.preferred_categories) if user_profile.preferred_categories else 'базовые'}

💡 **Рекомендации:**
Система автоматически адаптируется под твои предпочтения. 
Чем больше feedback ты даешь (👍/👎), тем точнее становятся уведомления!
        """

        await update.message.reply_text(preferences_text)

    async def feedback_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Команда для обратной связи"""
        feedback_text = """
💬 **ОБРАТНАЯ СВЯЗЬ И ОБУЧЕНИЕ СИСТЕМЫ**

Система использует ИИ для постоянного улучшения уведомлений:

🎯 **Как помочь системе учиться:**
1. Используй кнопки 👍/👎 под каждым уведомлением
2. Система анализирует твои предпочтения
3. Уведомления становятся более релевантными

📈 **Что система изучает:**
• Какие темы тебе интересны
• Какой уровень детализации предпочитаешь
• Оптимальную частоту уведомлений
• Предпочтительный формат сообщений

🔧 **Твои реакции влияют на:**
• Порог важности для уведомлений
• Группировку связанных изменений
• Персонализацию сообщений

Продолжай использовать кнопки реакций для улучшения системы! 🚀
        """

        await update.message.reply_text(feedback_text)

    async def help_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обработчик команды /help"""
        help_text = """
🆘 **СПРАВКА ПО КОМАНДАМ**

🔔 **Управление подписками:**
/subscribe - Подписаться на умные уведомления
/unsubscribe - Отписаться от уведомлений

🌐 **Управление мониторингом:**
/monitor [url] - Добавить сайт для отслеживания
/list - Показать все отслеживаемые сайты

📊 **Информация и настройки:**
/status - Статус мониторинга и статистика
/preferences - Настройки ИИ и персонализации
/feedback - Обучение системы и обратная связь
/test_notification - Тестовое уведомление

❓ **Помощь:**
/help - Показать эту справку

💡 **Примеры:**
/monitor https://example.com
/monitor https://news.com "Мои новости"
        """

        await update.message.reply_text(help_text)

    async def handle_reaction(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Обрабатывает реакции пользователя на уведомления"""
        query = update.callback_query
        await query.answer()

        user_id = query.from_user.id
        data = query.data

        if data.startswith('like'):
            reaction = UserReaction.LIKE
            reaction_text = "👍 Спасибо за feedback! Буду учитывать твои предпочтения."
        else:
            reaction = UserReaction.DISLIKE
            reaction_text = "👎 Понял, учту твои предпочтения в будущем."

        # Обновляем предпочтения пользователя
        notification_data = {'id': hash(query.message.text)}  # Упрощенная реализация

        self.notification_manager.update_user_preferences_based_on_feedback(
            user_id, reaction, notification_data
        )

        await query.edit_message_text(
            text=query.message.text + f"\n\n{reaction_text}",
            reply_markup=None
        )

    def start_monitoring_loop(self):
        """Запускает цикл мониторинга и отправки уведомлений"""

        def monitoring_worker():
            print("🚀 Запуск умного цикла мониторинга...")

            while True:
                try:
                    # Проверяем все URL на изменения
                    self.notification_manager.check_all_urls()

                    # Отправляем накопленные уведомления
                    asyncio.run(self.notification_manager.send_batch_notifications(self.bot))

                    # Ждем перед следующей проверкой
                    time.sleep(CONFIG['check_interval'])

                except Exception as e:
                    print(f"💥 Ошибка в цикле мониторинга: {e}")
                    time.sleep(60)

        monitoring_thread = threading.Thread(target=monitoring_worker, daemon=True)
        monitoring_thread.start()

    def start_bot(self):
        """Запускает бота"""
        print("🤖 Запуск умного Telegram бота с ИИ-фильтрацией...")
        print("💡 Пользователи автоматически подписываются при регистрации")
        print("⏰ Интервал проверки: 60 секунд")

        self.start_monitoring_loop()
        self.application.run_polling()


# ===== ЗАПУСК ПРИЛОЖЕНИЯ =====

def main():
    if not CONFIG['telegram_token']:
        print("❌ Ошибка: TELEGRAM_BOT_TOKEN не найден в .env файле")
        return

    # Инициализируем компоненты
    database = Database(CONFIG['database_file'])
    website_monitor = WebsiteMonitor(database)
    ai_system = AINotificationSystem(CONFIG['aitunnel_api_url'], CONFIG['aitunnel_api_key'])
    notification_manager = SmartNotificationManager(database, ai_system, website_monitor)

    # Создаем и запускаем бота
    bot = SmartMonitoringBot(CONFIG['telegram_token'], database, notification_manager)
    bot.start_bot()


if __name__ == "__main__":
    main()
