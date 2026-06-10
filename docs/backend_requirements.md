# Backend Requirements — Scouts (MVP)

## 1. Общая цель backend
Backend должен обеспечивать:
- поиск компаний
- сбор данных
- обогащение данных
- анализ компаний
- хранение лидов
- экспорт данных
И работать как API для frontend.

## 2. Общая архитектура backend
Backend состоит из следующих частей:
- API layer
- Auth module
- Search module
- Data pipeline
- Enrichment module
- AI module
- Export module
- Workers
- Database

Все тяжёлые операции выполняются в фоне через очереди задач.

## 3. API Layer
Backend должен предоставлять REST API.

Основные функции API:
- Authentication
- lead search
- lead filtering
- lead profile
- list management
- AI analysis
- export

Пример основных endpoint

Auth:
- `POST /auth/register`
- `POST /auth/login`
- `POST /auth/refresh`

Search:
- `POST /search`
- `GET /search/results`

Параметры:
- `Query`
- `Industry`
- `Country`
- `City`
- `company_size`
- `signals`

Companies:
- `GET /companies/{id}`
- `GET /companies`

Enrichment:
- `POST /companies/{id}/enrich`

AI Analysis:
- `POST /companies/{id}/analysis`

Lists:
- `POST /lists`
- `GET /lists`
- `POST /lists/{id}/companies`

Export:
- `POST /export`
- `GET /export/{id}`

## 4. Authentication Module
Backend должен поддерживать:
- user registration
- login
- JWT authentication
- refresh tokens
- password hashing

Требования:
- bcrypt / argon2 hashing
- JWT access tokens
- refresh tokens
- email uniqueness

## 5. Search Module
Отвечает за поиск лидов.

Функции:
1. обработка поискового запроса
2. фильтрация компаний
3. сортировка
4. пагинация

Поддерживаемые фильтры:
- industry
- country
- city
- company_size
- has_email
- has_phone
- has_linkedin
- signals
- score

## 6. Data Pipeline
Pipeline отвечает за поиск и обработку компаний.

Основной поток:
search
↓
collect
↓
normalize
↓
deduplicate
↓
enrich
↓
store

## 7. Source Collection
Backend должен уметь получать данные из:
- search engines
- business directories
- company websites
- maps
- startup directories

Тип данных:
- company name
- website
- location
- description

## 8. Deduplication
Система должна объединять одинаковые компании.

Основное правило:
- domain match

Дополнительные проверки:
- name similarity
- city match

## 9. Enrichment Module
После нахождения компании backend должен:
- сканировать сайт
- извлекать контакты
- извлекать страницы
- находить сигналы

Основные страницы для сканирования:
- `/`
- About
- Contact
- Services
- Careers
- Blog
- case-studies

Извлекаемые данные:
- emails
- phones
- social links
- services
- industries
- locations

## 10. Signals Extraction
Backend должен определять сигналы компании.

Примеры:
- has_blog
- has_case_studies
- has_pricing
- hiring
- multi_location
- ecommerce

А также сигналы возможностей:
- no_blog
- no_case_studies
- weak_seo
- no_cta

## 11. Lead Scoring
Каждая компания получает оценку.

Диапазон:
- 0–100

Факторы:
- search match
- contact availability
- signals
- data quality

Score хранится в базе.

## 12. AI Module
ИИ используется для:
- company summary
- problem detection
- opportunity detection
- outreach ideas

ИИ вызывается по запросу пользователя.

Backend должен:
- сформировать prompt
- передать данные модели
- сохранить результат

Модели:
- LLM через Ollama

## 13. Export Module
Backend должен позволять выгружать лиды.

Форматы:
- CSV
- XLSX

Экспорт должен выполняться асинхронно.

Pipeline:
export request
↓
export job
↓
generate file
↓
store file
↓
download link

## 14. Workers
Все тяжёлые операции выполняются workers.

Типы задач:
- search jobs
- crawl jobs
- enrichment jobs
- analysis jobs
- export jobs

Workers работают через очередь.

## 15. Queue System
Очередь используется для:
- crawling
- enrichment
- analysis
- export

Инфраструктура:
- Redis
- Celery / Dramatiq

## 16. Database
Основная база:
- PostgreSQL

Основные таблицы:
- Users
- Companies
- Contacts
- Signals
- Sources
- raw_pages
- company_analysis
- lead_lists
- lead_list_companies
- exports
- company_scores

## 17. Raw Data Storage
Система должна сохранять:
- HTML страниц
- источники данных

Это позволяет:
- перепарсить данные
- обновить enrichment

## 18. Anti-Ban Strategy
Crawler должен использовать:
- rate limiting
- per-domain limits
- random delays
- user-agent rotation
- queue workers

Запросы должны выглядеть как обычные браузерные.

## 19. Performance Requirements
Backend должен обеспечивать:
- search response < 3 seconds
- lead profile < 1 second

Pipeline операции могут выполняться в фоне.

## 20. Security Requirements
Backend должен поддерживать:
- secure password hashing
- JWT validation
- input validation
- rate limiting
- sanitize crawled data
- prevent prompt injection

## 21. Logging
Backend должен логировать:
- search requests
- crawl jobs
- enrichment jobs
- analysis jobs
- errors

## 22. Deployment
Backend должен запускаться через:
- Docker

Минимальная инфраструктура:
- FastAPI
- PostgreSQL
- Redis
- Ollama
- Workers

## Итог
Backend должен обеспечивать:
- поиск компаний
- сбор данных
- обогащение
- анализ
- lead scoring
- экспорт
- API для frontend

И поддерживать асинхронный pipeline обработки данных.

