# Архитектура Scouts Backend v1

## 1. Обзор

Scouts v1 — это backend на FastAPI + Celery для B2B-лидогенерации.  
Его базовые задачи:

- принимать поисковый запрос,
- генерировать/получать кандидатов-компании,
- обогащать данные компаний с сайтов,
- считать качество лида (score),
- запускать AI-анализ,
- управлять списками лидов,
- выгружать результаты.

В v1 платформа в основном работает как линейный pipeline с единой точкой входа поиска (`POST /search`) и фоновыми задачами для enrichment/analysis/export.

---

## 2. Архитектура верхнего уровня

### Основные компоненты runtime

- **Слой API (FastAPI)**: валидация запросов, защищенные endpoint’ы, постановка задач.
- **Слой сервисов**: бизнес-логика поиска, enrichment, scoring, analysis, lists, export.
- **Слой воркеров (Celery)**: асинхронное выполнение долгих операций.
- **PostgreSQL (SQLAlchemy models)**: каноническое хранилище пользователей, компаний, контактов, сигналов, score, анализа, списков и экспортов.
- **Redis**:
  - брокер/бэкенд Celery,
  - оперативное хранение статусов для polling поиска и анализа.

### Поток управления в v1

```text
Клиент
  -> endpoint FastAPI
  -> сервис создает async-задачу / состояние
  -> Celery task выполняет работу
  -> пишет в канонические таблицы (PostgreSQL)
  -> обновляет статус в Redis (для polling endpoint’ов)
```

### Поисковый поток v1 (упрощенно)

```text
POST /search
  -> app.services.search_service.create_search()
  -> очередь "search_job" (legacy path)
  -> app.workers.search_tasks.search_job
      -> app.services.search_provider.search_companies() [stub generator]
      -> app.services.search_service.save_companies()
  -> Redis хранит status + company_ids
GET /search/{id}/results читает Redis + строки из БД
```

---

## 3. Ключевые модули

### Auth

**Модули**
- `app/api/auth.py`
- `app/services/auth_service.py`

**Что делает**
- регистрация пользователя,
- логин и выдача токенов,
- refresh-токены.

**Как работает**
- API валидирует payload.
- Сервис выполняет логику паролей/JWT и работу с user-состоянием.
- Полностью синхронный путь (без Celery).

---

### Companies API

**Модули**
- `app/api/companies.py`
- `app/services/company_service.py`

**Что делает**
- листинг и фильтрация компаний,
- получение детальной карточки компании.

**Как работает в текущем коде**
- Листинг использует `ReadModelSearchService` (read model), с fallback на канонический запрос.
- Детальный endpoint читает канонические связи для полноты данных.

**Интерпретация для v1**
- Изначально этот контур был ориентирован на канонические таблицы; read model добавлялась позже как слой ускорения, но API-контракт остался тем же: list + detail для обнаруженных компаний.

---

### Search pipeline (старый)

**Модули**
- `app/api/search.py`
- `app/services/search_service.py`
- `app/services/search_provider.py`
- `app/workers/search_tasks.py`
- `app/schemas/search.py`

**Что делает**
- запускает search job,
- хранит статус поиска,
- получает кандидатов и сохраняет/обновляет компании.

**Как работает**
1. `POST /search` создает `search_id` и пишет `pending` в Redis.
2. Запускается воркер `search_job`.
3. Воркер вызывает `search_provider.search_companies(...)`.
4. `save_companies(...)` нормализует домен и дедуплицирует в основном по домену.
5. Redis хранит список company IDs и статус (`completed`/`failed`).
6. Клиент опрашивает `GET /search/{search_id}/results`.

**Async-поведение**
- Сам поиск асинхронный через Celery.
- Получение результата — polling через Redis + БД.

---

### Enrichment

**Модули**
- `app/api/enrichment.py`
- `app/services/enrichment_service.py`
- `app/workers/enrichment_tasks.py`

**Что делает**
- обходит страницы сайта (`/`, `/about`, `/contact`),
- извлекает email/phone/social,
- детектирует простые web-сигналы (`has_blog`, `has_pricing`, `has_careers`, `no_cta` и т.д.),
- сохраняет raw pages + contacts + signals.

**Как работает**
- API проверяет существование компании и наличие website.
- Асинхронная задача вызывает `run_enrichment(...)`.
- Сервис делает прямой HTTP crawl и regex extraction.
- Данные пишутся в канонические таблицы `raw_pages`, `contacts`, `signals`.

**Async-поведение**
- одна задача на запрос обогащения компании,
- ограниченные retries в воркере.

---

### Lead scoring

**Модули**
- `app/services/scoring_service.py`
- вызывается из `app/workers/enrichment_tasks.py`

**Что делает**
- вычисляет lead score (`0-100`) на основе:
  - наличия контактов,
  - заполненности профиля,
  - положительных сигналов.

**Как работает**
- Читает канонические строки company/contact/signal.
- Применяет детерминированные правила scoring.
- Делает upsert в `company_scores`.

**Async-поведение**
- Выполняется внутри enrichment-задачи после enrichment.

---

### Lead lists

**Модули**
- `app/api/lists.py`
- `app/services/lead_list_service.py`

**Что делает**
- создание и управление списками лидов,
- добавление/удаление компаний из списков,
- получение состава списка со score.

**Как работает**
- Синхронный CRUD по `lead_lists` и таблице связей.
- Сервис проверяет ownership и базовую идемпотентность add/remove операций.

---

### AI analysis

**Модули**
- `app/api/analysis.py`
- `app/services/analysis_service.py`
- `app/workers/analysis_tasks.py`

**Что делает**
- формирует summary, pain points и opportunities компании с помощью LLM.

**Как работает**
1. API валидирует компанию и проверяет существующий анализ.
2. В Redis ставится статус (`pending`/`running`).
3. Воркер вызывает `run_analysis(...)`.
4. Сервис строит prompt по company + signals.
5. Вызывает Ollama (`/api/generate`).
6. Парсит JSON-ответ и делает upsert `company_analysis`.
7. Обновляет Redis-статус для polling endpoint.

**Async-поведение**
- анализ выполняется асинхронно в Celery.
- статусы и ошибки хранятся в Redis для дешевого polling.

---

### Export

**Модули**
- `app/api/export.py`
- `app/services/export_service.py`
- `app/workers/export_tasks.py`

**Что делает**
- экспортирует выбранные компании/содержимое списка в CSV/XLSX.

**Как работает**
1. API создает export record (`pending`).
2. Воркер получает source company IDs (список или явные IDs).
3. Воркер собирает companies, contacts, signals, scores.
4. Пишет файл в `/app/exports`.
5. Обновляет статус export record и отдает URL скачивания.

**Async-поведение**
- генерация экспорта асинхронная через Celery.
- API дает endpoint статуса и endpoint скачивания.

---

## 4. Потоки данных

### Поток поиска (v1)

```text
POST /search
  -> create_search() пишет статус в Redis
  -> Celery search_job
      -> search_provider (stub генератор компаний)
      -> save_companies() upsert канонических компаний
      -> store company_ids + status в Redis
GET /search/{id}/results
  -> читает status + IDs из Redis
  -> загружает компании из БД
```

### Поток enrichment

```text
POST /companies/{id}/enrich
  -> enrichment_job
      -> crawl страниц сайта
      -> сохранение raw pages
      -> извлечение/сохранение contacts
      -> детект/сохранение signals
      -> calculate_score()
```

### Поток анализа

```text
POST /companies/{id}/analysis
  -> Redis status: pending/running
  -> analysis_job
      -> build prompt из канонических данных
      -> call Ollama
      -> save analysis table
      -> Redis status: completed/failed
GET /companies/{id}/analysis делает polling статуса/данных
```

### Поток экспорта

```text
POST /export
  -> create export record (pending)
  -> export_job
      -> сбор компаний и связанных данных
      -> запись CSV/XLSX на filesystem
      -> обновление export status
GET /export/{id}, /export/{id}/download
```

---

## 5. Ограничения v1

Ниже перечислены ограничения, которые видны при рассмотрении legacy-пути (`/search`, `search_provider`, монолитный enrichment/search flow) как поведения v1.

### 5.1 Нет разделения database search и discovery

- Старый вход `POST /search` смешивает acquisition и serving.
- Доступность результата зависит от фонового выполнения и состояния в Redis, а не от явного режима поиска.
- Влияние на продукт: неочевидный UX и сложнее выдерживать SLA (быстрый DB lookup и медленный acquisition не разведены).

### 5.2 Scraping/discovery путь не production-grade

- `app/services/search_provider.py` явно реализован как stub-генератор данных.
- Он не представляет реального внешнего acquisition и устойчивого краулинга.
- Влияние на продукт: низкое доверие к качеству и свежести найденных данных.

### 5.3 Нет source adapter abstraction в v1-пути

- В legacy search-пути нет плагинных контрактов источников, capability metadata и registry-based routing.
- Влияние на продукт: добавление реальных источников требует правки core-flow, растет связность и риск регрессий.

### 5.4 Нет антибан-контуров в старом пути

- Legacy search не имеет полноценной per-source/per-domain оркестрации антибана.
- Влияние на продукт: хрупкость при rate-limit, блокировках и деградации источников.

### 5.5 Нет выделенного verification layer в старом пути

- Enrichment собирает контакты, но в старом контуре нет структурированного verification pipeline и confidence scoring как отдельной trust-модели.
- Влияние на продукт: более слабая уверенность в валидности контактов и качестве ранжирования.

### 5.6 Нет подсистемы dataset ingestion в старом пути

- В исходной архитектуре отсутствует отдельная batch ingestion модель (регистрация источника, import jobs, chunked records).
- Влияние на продукт: нельзя надежно подключать крупные внешние датасеты с наблюдаемостью и повторным прогоном.

### 5.7 Нет явной read-model границы в исходном дизайне

- Изначальная архитектура была ориентирована на канонические таблицы; projection-based serving добавлялся позже как слой hardening.
- Влияние на продукт (до read models): тяжелые join’ы, медленнее list/search, слабее разделение online/offline.

### 5.8 Нет четкой queue-specialization границы в исходной архитектуре

- Модель v1 — «задача уходит в background», а не строгая изоляция очередей по типам нагрузки.
- Влияние на продукт: тяжелые задачи могут конкурировать с latency-sensitive path.

### 5.9 Слабые границы масштабирования

- Search, acquisition, enrichment, scoring и analysis не были чисто разделены на детерминированные подпайплайны.
- Влияние на продукт: сложнее локализовать инциденты, грубая retry-семантика, ограниченное горизонтальное масштабирование по функциям.

---

## Приложение: снимок архитектуры v1

```text
         +--------------------+
Клиент ->| FastAPI endpoints  |
         +---------+----------+
                   |
                   v
         +--------------------+
         | Service functions  |
         +---------+----------+
                   |
          async task dispatch
                   v
         +--------------------+
         | Celery workers     |
         | search/enrich/...  |
         +---------+----------+
                   |
                   v
         +--------------------+      +------------------+
         | PostgreSQL         |<---->| Redis status keys|
         | canonical tables   |      | + broker/backend |
         +--------------------+      +------------------+
```

