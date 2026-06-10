# Backend Plan — Scouts MVP

Пошаговый план разработки backend. Каждый шаг — самодостаточный блок, после которого система работает и её можно тестировать.

Стек: **FastAPI · PostgreSQL · Redis · Celery · Docker**

---

## Шаг 1 — Настройка проекта и инфраструктуры

**Цель:** Получить работающее окружение, в котором можно писать код.

**Что реализовать:**
- Структура проекта: `app/`, `app/api/`, `app/models/`, `app/services/`, `app/workers/`
- `docker-compose.yml` с сервисами: `api`, `postgres`, `redis`, `worker`
- `Dockerfile` для FastAPI-приложения
- Базовый `main.py` с FastAPI — health check endpoint `GET /health`
- `.env` файл и загрузка конфига через `pydantic-settings`
- Зависимости: `fastapi`, `uvicorn`, `sqlalchemy`, `alembic`, `psycopg2-binary`, `redis`, `celery`, `python-jose`, `passlib`, `httpx`

**Ожидаемый результат:**
- `docker-compose up` поднимает все сервисы
- `GET /health` возвращает `{"status": "ok"}`
- Проект запускается без ошибок

---

## Шаг 2 — База данных и миграции

**Цель:** Создать все основные таблицы для MVP одной миграцией.

**Что реализовать:**
- Подключение SQLAlchemy + Alembic
- Модели и таблицы:
  - `users` — id, email, hashed_password, created_at
  - `companies` — id, name, domain, website, description, industry, country, city, company_size, linkedin_url, status, created_at
  - `contacts` — id, company_id, email, phone, source
  - `signals` — id, company_id, key, value (has_blog, has_pricing и т.д.)
  - `company_scores` — id, company_id, score (0–100), factors (JSON)
  - `raw_pages` — id, company_id, url, html, crawled_at
  - `company_analysis` — id, company_id, summary, pain_points, opportunities, created_at
  - `lead_lists` — id, user_id, name, created_at
  - `lead_list_companies` — id, list_id, company_id
  - `exports` — id, user_id, status, file_path, created_at
- Первая миграция через Alembic

**Ожидаемый результат:**
- `alembic upgrade head` создаёт все таблицы в PostgreSQL
- Схема покрывает весь MVP без изменений в будущих шагах

---

## Шаг 3 — Авторизация

**Цель:** Пользователь может зарегистрироваться, войти и получить JWT-токен.

**Что реализовать:**
- `POST /auth/register` — регистрация (email + password), хэширование через `bcrypt`
- `POST /auth/login` — возвращает `access_token` + `refresh_token`
- `POST /auth/refresh` — обновление access_token по refresh_token
- JWT через `python-jose`: access_token живёт 30 мин, refresh_token — 7 дней
- Dependency `get_current_user` — проверка токена для защищённых endpoint'ов
- Валидация: уникальность email, минимальная длина пароля

**Ожидаемый результат:**
- Регистрация создаёт пользователя в БД
- Логин возвращает токены
- Защищённые endpoint'ы отдают 401 без токена

---

## Шаг 4 — API компаний

**Цель:** Пользователь может смотреть карточки компаний и список лидов.

**Что реализовать:**
- `GET /companies` — список компаний с фильтрами и пагинацией
  - Фильтры: `industry`, `country`, `city`, `company_size`, `has_email`, `has_phone`, `has_linkedin`, `score_min`
  - Сортировка: по `score`, `name`, `created_at`
  - Пагинация: `page`, `limit`
- `GET /companies/{id}` — полная карточка компании
  - Включает: основные данные, contacts, signals, score, analysis (если есть)
- Pydantic-схемы для ответов: `CompanyListItem`, `CompanyDetail`

**Ожидаемый результат:**
- Frontend может получать список компаний и открывать карточку
- Фильтры и сортировка работают через query-параметры

---

## Шаг 5 — Поиск компаний

**Цель:** Пользователь вводит запрос, система запускает поиск и возвращает лиды.

**Что реализовать:**
- `POST /search` — принимает параметры запроса, создаёт задачу в очереди, возвращает `search_id`
  - Параметры: `query`, `industry`, `country`, `city`, `company_size`
- `GET /search/{search_id}/results` — статус задачи и доступные результаты
- Celery-задача `search_job`:
  - Принимает параметры поиска
  - Запускает базовый сбор компаний (на старте — парсинг одного источника, например, поиск через SerpAPI или scraping)
  - Нормализует данные: имя, домен, локация
  - Дедупликация по домену (`domain match`)
  - Сохраняет компании в `companies`
  - Обновляет статус задачи в Redis

**Ожидаемый результат:**
- `POST /search` мгновенно возвращает `search_id`
- Worker в фоне собирает компании
- `GET /search/{search_id}/results` отдаёт найденные компании по мере их поступления

---

## Шаг 6 — Enrichment

**Цель:** После нахождения компании система автоматически дополняет её данными с сайта.

**Что реализовать:**
- `POST /companies/{id}/enrich` — запускает enrich-задачу вручную
- Celery-задача `enrichment_job`:
  - Скачивает страницы сайта: `/`, `/about`, `/contact`, `/services`, `/blog`, `/careers`
  - Сохраняет HTML в `raw_pages`
  - Извлекает из HTML:
    - emails (regex)
    - phones (regex)
    - social links (linkedin, instagram, facebook)
  - Сохраняет контакты в `contacts`
  - Определяет сигналы и сохраняет в `signals`:
    - `has_blog`, `has_case_studies`, `has_pricing`, `has_careers`
    - `no_blog`, `no_case_studies`, `no_cta`
- Rate limiting: задержки между запросами, смена User-Agent

**Ожидаемый результат:**
- После enrichment карточка компании содержит email, телефон, ссылки
- Сигналы отображаются на карточке
- HTML сохранён для возможного повторного парсинга

---

## Шаг 7 — Lead Scoring

**Цель:** Каждая компания получает числовую оценку качества.

**Что реализовать:**
- Функция `calculate_score(company_id)` — вызывается автоматически после enrichment
- Факторы и веса:
  - `has_email` → +25
  - `has_phone` → +15
  - `has_linkedin` → +10
  - сигналы роста (`has_blog`, `has_pricing`) → +5 каждый
  - заполненность данных (name, description, city) → до +20
  - сигналы проблем (`no_blog`, `no_cta`) → считаются как opportunity (не штраф)
- Итоговый score: 0–100, сохраняется в `company_scores`
- Score возвращается в `GET /companies` и `GET /companies/{id}`

**Ожидаемый результат:**
- У каждой обогащённой компании есть score
- Список компаний можно сортировать по score
- Score обновляется при повторном enrichment

---

## Шаг 8 — Списки лидов

**Цель:** Пользователь может сохранять компании в именованные списки.

**Что реализовать:**
- `POST /lists` — создать список (name)
- `GET /lists` — список всех списков пользователя
- `GET /lists/{id}` — список с компаниями
- `POST /lists/{id}/companies` — добавить компанию в список
- `DELETE /lists/{id}/companies/{company_id}` — убрать из списка
- Всё привязано к авторизованному пользователю

**Ожидаемый результат:**
- Пользователь создаёт список "Berlin agencies" и добавляет туда компании
- Список доступен после перезахода в аккаунт

---

## Шаг 9 — AI анализ компании

**Цель:** По запросу пользователя система генерирует краткий AI-анализ компании.

**Что реализовать:**
- `POST /companies/{id}/analysis` — запускает задачу анализа, возвращает `analysis_id`
- `GET /companies/{id}/analysis` — возвращает готовый результат (или статус)
- Celery-задача `analysis_job`:
  - Собирает данные компании из БД: name, description, contacts, signals
  - Формирует prompt:
    ```
    Компания: {name}
    Описание: {description}
    Сигналы: {signals}
    Задача: кратко опиши бизнес, выдели возможные проблемы и точки роста.
    ```
  - Отправляет запрос в Ollama (`http://ollama:11434/api/generate`)
  - Сохраняет результат в `company_analysis`: `summary`, `pain_points`, `opportunities`
- Если Ollama недоступна — возвращает ошибку, не ломает остальной функционал

**Ожидаемый результат:**
- Пользователь нажимает "Generate AI analysis" — через несколько секунд видит результат
- Анализ сохраняется и не генерируется повторно при следующем открытии карточки

---

## Шаг 10 — Экспорт

**Цель:** Пользователь скачивает базу лидов в CSV или XLSX.

**Что реализовать:**
- `POST /export` — создаёт задачу экспорта
  - Параметры: `format` (csv/xlsx), `list_id` или `company_ids[]`
- `GET /export/{id}` — статус + ссылка на скачивание когда готово
- `GET /export/{id}/download` — отдаёт файл
- Celery-задача `export_job`:
  - Выбирает компании из БД по параметрам
  - Собирает поля: company, website, email, phone, linkedin, signals, score
  - Генерирует CSV через `csv` или XLSX через `openpyxl`
  - Сохраняет файл локально (в `./exports/`)
  - Обновляет статус и путь в таблице `exports`

**Ожидаемый результат:**
- Экспорт выполняется асинхронно, не блокирует интерфейс
- Пользователь получает ссылку и скачивает файл

---

## Шаг 11 — Финальная полировка перед релизом

**Цель:** Привести backend в production-ready состояние для MVP.

**Что реализовать:**
- Input validation: Pydantic-валидация на всех endpoint'ах
- Rate limiting: `slowapi` для защиты от злоупотреблений
- Логирование: структурированные логи через `logging` — search, crawl, enrich, errors
- CORS: разрешить запросы от frontend-домена
- Обработка ошибок: единый формат `{"error": "...", "detail": "..."}` на все 4xx/5xx
- `GET /health` расширить: проверка соединения с БД и Redis
- Документация: FastAPI автоматически генерирует `/docs` (Swagger)

**Ожидаемый результат:**
- Backend готов к подключению frontend
- Ошибки логируются, API задокументирован
- Система стабильно работает под базовой нагрузкой

---

## Итоговая последовательность

| Шаг | Что делаем | Результат |
|-----|-----------|-----------|
| 1 | Настройка проекта | Docker + FastAPI запущены |
| 2 | База данных | Все таблицы созданы |
| 3 | Авторизация | JWT регистрация и вход |
| 4 | API компаний | Список и карточка компании |
| 5 | Поиск | Асинхронный поиск через worker |
| 6 | Enrichment | Сбор контактов и сигналов с сайта |
| 7 | Lead Scoring | Оценка каждой компании 0–100 |
| 8 | Списки лидов | Сохранение и управление лидами |
| 9 | AI анализ | Генерация анализа через Ollama |
| 10 | Экспорт | Скачивание базы в CSV/XLSX |
| 11 | Полировка | Валидация, логи, CORS, rate limit |
