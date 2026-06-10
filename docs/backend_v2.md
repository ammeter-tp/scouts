# Архитектура Scouts Backend v2

## 1. Обзор

Scouts v2 — это production-ориентированная платформа acquisition + serving для B2B lead discovery.  
Архитектура уходит от одного legacy-поискового контура к многослойной системе с явными границами:

- интерпретация поискового намерения,
- детерминированное стратегическое планирование,
- разделенные execution paths (database vs discovery),
- acquisition через source adapters,
- anti-ban и контроль health fetch-слоя,
- parse/normalize/merge pipeline,
- verification,
- dataset ingestion,
- read-model serving,
- изолированные очереди и специализированные воркеры.

Платформа в первую очередь data-pipeline-centric: AI-анализ присутствует, но ключевая ценность — acquisition quality, canonicalization, verification и быстрая выдача.

---

## 2. Архитектура системы

### 2.1 Основные слои

- **API-слой**
  - `app/api/search.py` (legacy path),
  - `app/api/search_v2.py` (database/discovery/auto),
  - `app/api/discovery.py` (управление job + source registry),
  - доменные API (`companies`, `analysis`, `enrichment`, `lists`, `export`).
- **Слой Query Intelligence**
  - `app/search/intelligence/query_normalizer.py`
  - `app/search/intelligence/strategy_service.py`
  - `app/search/intelligence/source_selector.py`
  - `app/search/intelligence/budget_estimator.py`
- **Discovery-подсистема**
  - `app/discovery/services/discovery_service.py`
  - `app/discovery/services/orchestrator.py`
  - `app/discovery/workers/discovery_tasks.py`
  - `app/discovery/models/*` для jobs/sources/results.
- **Fetch Layer**
  - `app/discovery/fetch/models.py` (`crawl_runs`, `fetch_requests`, `fetch_results`, `raw_artifacts`)
  - `app/discovery/fetch/service.py`, `tasks.py`, `browser_tasks.py`.
- **Anti-ban Foundation**
  - `app/discovery/fetch/rate_limit.py`
  - `app/discovery/fetch/cooldown.py`
  - `app/discovery/fetch/health.py`
  - `app/discovery/fetch/headers.py`
  - `app/discovery/fetch/policies.py`.
- **Слой обработки (Processing Layer)**
  - Parse persistence: `app/discovery/parse/*`
  - Normalization: `app/discovery/normalize/service.py`
  - Match/Merge: `app/discovery/merge/matcher.py`, `merger.py`, `tasks.py`
  - Модель provenance: `FieldProvenance` в parse models.
- **Verification Layer**
  - `app/discovery/verification/*` (email/phone/social/summary + tasks/models).
- **Dataset Ingestion Layer**
  - `app/discovery/datasets/*` (source registry, import jobs, chunk workers, adapters/parsers).
- **Read Models**
  - `app/read_models/company_read_model.py`
  - `app/read_models/projector.py`
  - `app/read_models/search_service.py`
  - `app/read_models/tasks.py`.
- **Queue Layer**
  - Константы очередей: `app/core/queues.py`
  - Топология/маршрутизация Celery: `app/workers/celery_app.py`.

### 2.2 Высокоуровневый execution flow

```text
Запрос пользователя
  -> Query Intelligence (normalize + interpret)
  -> SearchStrategyService строит SearchPlan
  -> Роутинг:
       A) Database path (запрос к read model)
       B) Discovery path (job + orchestrator + fetch + processing)
       C) Hybrid path (DB затем discovery/fallback)
  -> Результаты + при необходимости tracking discovery job
```

---

## 3. Режимы поиска

### 3.1 Database Search

**Endpoint**
- `POST /search/database` в `app/api/search_v2.py`

**Выполнение**
- Вызывает `ReadModelSearchService.search(...)` по `company_read_models`.
- Возвращает синхронный пагинированный `DatabaseSearchResponse`.

**Назначение**
- low-latency выдача по уже канонизированным компаниям.

---

### 3.2 Discovery Search

**Endpoint**
- `POST /search/discovery` в `app/api/search_v2.py`

**Выполнение**
- Создает `DiscoveryJob` + `DiscoveryJobSource` через `DiscoveryService.create_job`.
- Диспатчит задачу `discovery.start_discovery_job`.
- Возвращает `202` с `job_id`.

**Назначение**
- асинхронный acquisition, когда в базе недостаточно релевантных лидов.

---

### 3.3 Auto Mode

**Endpoint**
- `POST /search/auto` в `app/api/search_v2.py`

**Выполнение**
1. Нормализация запроса через `QueryNormalizationService.interpret(...)`.
2. Построение плана через `SearchStrategyService.build_plan(...)`.
3. Проверка покрытия базы через `ReadModelSearchService.estimate_coverage(...)`.
4. Выбор детерминированного исхода:
   - `DATABASE_ONLY`
   - `DISCOVERY_ONLY`
   - `DATABASE_THEN_DISCOVERY`
   - `DATABASE_WITH_DISCOVERY_FALLBACK`
5. При необходимости запуск discovery с per-source budget.

**Назначение**
- детерминированный роутинг с объяснимыми причинами и ограниченным бюджетом.

---

## 4. Discovery-подсистема

### 4.1 Основные компоненты

- **API**
  - Launch/poll/results/cancel в `app/api/search_v2.py`.
  - Управление job и source sync в `app/api/discovery.py`.
- **Service**
  - `DiscoveryService` управляет созданием job, выбором source, polling-view, cancel и sync источников.
- **Orchestrator**
  - `DiscoveryOrchestrator` координирует fan-out/fan-in, retries, state transitions, финализацию и watchdog.
- **Workers**
  - `app/discovery/workers/discovery_tasks.py` для launch/source-run/refresh/watchdog.

### 4.2 Ключевая модель данных

- `discovery_sources`
- `discovery_jobs`
- `discovery_job_sources`
- `discovery_job_results`

### 4.3 Сквозной discovery pipeline

```text
Discovery-запрос
  -> DiscoveryJobCreate
  -> сохраняются discovery_jobs + discovery_job_sources
  -> start_discovery_job
  -> orchestrator.dispatch_source_tasks
  -> run_discovery_source для каждого source
       -> adapter.build_search_requests
       -> выполнение в fetch layer
       -> adapter.parse_search_response
       -> parse persistence
       -> normalize+merge tasks
       -> dispatch verification
  -> orchestrator refresh/finalize
  -> результаты доступны через polling endpoint’ы
```

---

## 5. Source Adapter Layer

### 5.1 Контракт и реестр

- Базовый контракт: `app/discovery/adapters/base.py` (`BaseSourceAdapter` + типизированные DTO).
- Registry/factory: `app/discovery/adapters/factory.py`.
- Регистрация через декоратор (`@register_adapter("source_id")`), без hardcoded ветвлений.

### 5.2 Ответственность адаптеров

- объявлять `source_metadata`, `capabilities`, `rate_policy`,
- строить request specs,
- парсить raw responses,
- классифицировать source-specific ошибки.

Адаптеры **не**:
- выполняют HTTP I/O напрямую,
- управляют очередями,
- пишут в канонические таблицы.

### 5.3 Реализованные адаптеры

- `website` (`app/discovery/adapters/website.py`)
- `directory_stub` (`app/discovery/adapters/directory_stub.py`)
- `dataset_stub` (`app/discovery/adapters/dataset_stub.py`)

---

## 6. Fetch Layer

### 6.1 Модель хранения

В `app/discovery/fetch/models.py`:

- **`crawl_runs`**: execution batch для одного запуска source в discovery.
- **`fetch_requests`**: материализованные URL-level work items.
- **`fetch_results`**: результат каждой попытки (поддержка retries/history).
- **`raw_artifacts`**: метаданные сохраненного response-body (payload вынесен в storage backend).

### 6.2 Модель выполнения

- `FetchService` (в `fetch/service.py`) материализует и исполняет запросы.
- Задачи в `fetch/tasks.py` дают асинхронное разделение фаз:
  - `fetch.execute_fetch_request`
  - `fetch.process_fetch_artifact`
  - `fetch.finalize_crawl_run_if_ready`
- Browser path изолирован через `browser_fetch_q`.

### 6.3 Практический эффект

Fetch layer делает выполнение запросов наблюдаемым и воспроизводимым:

- у каждой попытки есть persisted status/error/latency,
- артефакты сохраняются с метаданными,
- прогресс/финализация crawl run выражены явно.

---

## 7. Anti-Ban System

Реализован в `app/discovery/fetch/*`:

- `rate_limit.py`: per-source/per-domain sliding-window throttling (Redis + fallback in-memory),
- `cooldown.py`: cooldown-окна после block/rate-limit паттернов,
- `health.py`: `source_health_stats` и переходы health-state (`healthy`, `degraded`, `cooldown`, `paused`),
- `headers.py`: поддержка header/profile rotation,
- `policies.py`: policy resolver и backoff-правила.

### Контур управления anti-ban

```text
fetch attempt
  -> классификация исхода (success/timeout/rate_limited/blocked/...)
  -> обновление health-счетчиков source/domain
  -> применение cooldown/backoff policy
  -> retry или defer в рамках bounded policy
```

Этот контур операционно отделен от adapter parsing logic.

---

## 8. Processing Layer

### 8.1 Parsing

- Parsed-сущности в `app/discovery/parse/models.py`:
  - `ParsedCompany`
  - `ParsedContact`
  - `ParsedSocial`
  - `FieldProvenance`
- Сервис persistence: `app/discovery/parse/service.py`.

### 8.2 Normalization

- `app/discovery/normalize/service.py` стандартизует:
  - names, domains, URLs, contacts, locations и т.д.

### 8.3 Canonical match + merge

- Matcher: `app/discovery/merge/matcher.py`
- Merger: `app/discovery/merge/merger.py`
- Task orchestrator: `app/discovery/merge/tasks.py`

Pipeline (`normalize_and_merge_parsed_company`):

```text
ParsedCompany
  -> normalize
  -> find canonical match
  -> merge_or_create canonical Company
  -> link DiscoveryJobResult.company_id
  -> increment normalized counters
  -> dispatch verification + read-model refresh
```

### 8.4 Field provenance

`FieldProvenance` фиксирует lineage от источника к каноническому полю и confidence-контекст при merge.

---

## 9. Verification Layer

### 9.1 Компоненты

- Сервисы:
  - `verification/email.py`
  - `verification/phone.py`
  - `verification/social.py`
  - `verification/summary.py`
- Модели:
  - `EmailVerification`
  - `PhoneVerification`
  - `SocialVerification`
  - `VerificationSummary`
- Задачи:
  - `verify_email_contact`
  - `verify_phone_contact`
  - `verify_social_link`
  - `refresh_verification_summary`
  - `dispatch_verification_for_parsed_company`

### 9.2 Поведение

- Verification выполняется асинхронно в выделенной очереди.
- Сервисы идемпотентны и могут пропускать свежие уже-проверенные результаты.
- Summary пересчитывается и затем триггерит refresh read model.

### 9.3 Выходные сигналы

Verification питает trust-поля продукта:

- наличие verified email/phone,
- валидность social,
- агрегированный verification score.

---

## 10. Dataset Ingestion

### 10.1 Модель данных

В `app/discovery/datasets/models.py`:

- `dataset_sources`: реестр источников + mapping config.
- `dataset_import_jobs`: lifecycle batch-импорта и счетчики.
- `dataset_records`: row-level payload, status, dedup identity, canonical linkage.

### 10.2 Worker pipeline

`app/discovery/datasets/tasks.py`:

1. `dataset.start_dataset_import_job`
   - планирует chunks по файлу и диспатчит chunk tasks.
2. `dataset.process_dataset_chunk`
   - читает ограниченный диапазон строк,
   - создает `DatasetRecord`,
   - обрабатывает запись через import service.
3. `dataset.finalize_dataset_import_job`
   - вычисляет terminal status (`completed`, `partial`, `failed`).

### 10.3 Интеграция с каноническими данными

Обработка dataset records переиспользует normalize/merge семантику и записывает canonical company linkages через обработанные записи.

---

## 11. Read Models

### 11.1 Структура

- Read model table: `company_read_models` (`app/read_models/company_read_model.py`)
- Projector: `CompanyReadModelProjector` (`app/read_models/projector.py`)
- Serving search: `ReadModelSearchService` (`app/read_models/search_service.py`)

### 11.2 Источники данных для projection

Projector собирает данные из:

- канонических company fields,
- score (`company_scores`),
- verification summary,
- агрегатов signals,
- агрегатов discovery results,
- enrichment timestamps.

### 11.3 Роль в serving-контуре

- Database search endpoint’ы запрашивают read model в первую очередь.
- Есть fallback на канонический запрос, если read model пуста.
- Это разделяет сложность write-side и latency read-side.

---

## 12. Архитектура очередей

### 12.1 Определения очередей

Из `app/core/queues.py`, маршрутизация в `app/workers/celery_app.py`:

- `database_search_q`
- `discovery_q`
- `fetch_q`
- `browser_fetch_q`
- `parse_q`
- `normalize_q`
- `verification_q`
- `analysis_q`
- `export_q`
- `dataset_import_q`
- `read_model_q`
- `maintenance_q`
- `celery` (default safety net)

### 12.2 Модель специализации воркеров

Группы очередей явно изолированы по типу нагрузки:

- online/search,
- orchestration,
- network fetch,
- browser fetch,
- parsing/normalization,
- verification,
- AI analysis,
- export,
- dataset batch,
- read-model projection,
- maintenance.

Это предотвращает starvation latency-sensitive workflows тяжелыми задачами (analysis/import/export).

---

## 13. Сквозные потоки

### 13.1 Discovery flow

```text
POST /search/discovery или /search/auto
  -> DiscoveryService.create_job
  -> start_discovery_job
  -> dispatch source tasks
  -> для каждого source:
       build fetch specs через adapter
       execute fetch requests (с anti-ban контролем)
       parse responses
       persist parsed entities
       normalize + canonical merge
       verify contacts/socials
       refresh read model
  -> progress/finalization job
  -> polling /search/discovery/{job_id} и /results
```

### 13.2 Database search flow

```text
POST /search/database (или auto, выбравший DB)
  -> ReadModelSearchService.search
  -> запрос к company_read_models + pagination + filters + sort
  -> синхронный ответ
```

### 13.3 Dataset ingestion flow

```text
POST запрос на импорт датасета
  -> create DatasetImportJob
  -> start_dataset_import_job
  -> process_dataset_chunk x N
  -> per row: record + process + merge linkage
  -> finalize_dataset_import_job
```

### 13.4 Verification flow

```text
normalize_and_merge_parsed_company
  -> dispatch_verification_for_parsed_company
      -> verify_email_contact / verify_phone_contact / verify_social_link
      -> refresh_verification_summary
      -> dispatch read model refresh
```

---

## 14. Ключевые улучшения относительно v1

### 14.1 Разделение поиска и прозрачность режимов

- **v1**: единый legacy `/search` со смешанными обязанностями.
- **v2**: явные `/search/database`, `/search/discovery`, `/search/auto`.

**Эффект**: продукт может отдельно давать быстрый DB-поиск и live-discovery при сохранении единого auto-опыта.

### 14.2 Реальный discovery engine

- **v1**: stub search provider и базовый async-поток.
- **v2**: lifecycle `DiscoveryJob`, per-source fan-out, state machine orchestrator, retries, watchdog, result tracking.

**Эффект**: acquisition стал наблюдаемым, восстанавливаемым и failure-isolated на уровне источника.

### 14.3 Adapter-архитектура

- **v1**: нет adapter boundary в legacy search path.
- **v2**: типизированные adapter contracts + registry + capability metadata.

**Эффект**: источники можно добавлять/заменять без переписывания orchestration core.

### 14.4 Production fetch + anti-ban контуры

- **v1**: прямой crawl в enrichment и отсутствие отдельного anti-ban foundation.
- **v2**: модель fetch requests/results/artifacts + rate/cooldown/health/policy control.

**Эффект**: давление на источники контролируется, а инциденты диагностируются по слоям.

### 14.5 Verification как first-class подсистема

- **v1**: контакты находились, но trust-scoring был ограничен.
- **v2**: async verification email/phone/social и summary scoring.

**Эффект**: ранжирование лидов использует явные trust-сигналы.

### 14.6 Dataset ingestion pipeline

- **v1**: нет выделенной batch-ingestion подсистемы.
- **v2**: source registry, import jobs, chunked processing, record-level status.

**Эффект**: open/bulk data можно надежно подключать без влияния на live discovery.

### 14.7 Read-model serving

- **v1**: канонико-ориентированное чтение.
- **v2**: денормализованная projection с async refresh.

**Эффект**: ниже стоимость запросов и лучше API latency при росте нагрузки.

### 14.8 Изоляция очередей и специализация

- **v1**: фоновые задачи были, но слабая функциональная изоляция.
- **v2**: строгая queue topology и per-task routing.

**Эффект**: лучше tail latency и безопаснее масштабирование гетерогенных workload’ов.

### 14.9 Query intelligence и детерминированное планирование

- **v1**: нет pre-execution strategy model.
- **v2**: structured query interpretation + strategy outcomes + source selection + budget estimation.

**Эффект**: auto-mode объясним и операционно ограничен, а не «черная ветка».

---

## 15. Дизайн-принципы

### 15.1 Разделение online и offline контуров

- Online-serving path (database search/read model) отделен от тяжелого acquisition/import processing.

### 15.2 Детерминированные пайплайны

- Планирование поиска, выбор источников и бюджетирование rule-based и воспроизводимы при одинаковом input/state.

### 15.3 Data-first архитектура

- Качество канонических сущностей, provenance, verification и projection — базовые системные приоритеты.

### 15.4 Async-first выполнение

- Discovery, fetch, parse, merge, verification, dataset import, analysis, export выполняются через изолированные очереди.

### 15.5 Расширяемость через контракты

- Adapter contract, fetch model и merge/verification hooks дают стабильные extension points без controller-level spaghetti.

---

## Приложение A: макро-диаграмма v2

```text
                       +-------------------+
Запрос User/API -----> | Query Intelligence|
                       | normalize + plan  |
                       +---------+---------+
                                 |
                 +---------------+----------------+
                 |                                |
                 v                                v
      +------------------------+      +-----------------------------+
      | Database Search Path   |      | Discovery Path              |
      | ReadModelSearchService |      | DiscoveryService/Orchestrator|
      +-----------+------------+      +--------------+--------------+
                  |                                  |
                  v                                  v
      +------------------------+        +----------------------------+
      | company_read_models    |        | adapters -> fetch layer    |
      +------------------------+        | -> parse/normalize/merge   |
                                        | -> verification            |
                                        | -> read-model refresh      |
                                        +----------------------------+
```

## Приложение B: карта очередей по доменам

```text
database_search_q : online read path
discovery_q       : orchestration + watchdog
fetch_q           : network request execution
browser_fetch_q   : browser-rendered fetch path
parse_q           : parse/artifact processing
normalize_q       : normalization + canonical merge
verification_q    : email/phone/social verification
analysis_q        : LLM analysis + enrichment jobs
export_q          : file export generation
dataset_import_q  : batch dataset ingestion
read_model_q      : projection refresh
maintenance_q     : rebuild/backfill/admin jobs
```

