# Product Architecture Map — Scouts

## Уровень 1 — Пользователь
User

взаимодействует с:
Frontend

## Уровень 2 — Frontend
Frontend отвечает за:
- UI
- Поиск
- Таблицы
- карточки компаний

Основные страницы:
- Dashboard
- Search
- Lead Table
- Company Profile
- Lists
- Export

Frontend обращается к:
Backend API

## Уровень 3 — Backend API
Backend написан на:
FastAPI

Он управляет:
- Users
- Search
- Companies
- Lists
- Analysis
- export

API вызывает:
- database
- workers
- AI service

## Уровень 4 — Data Pipeline
Это ядро системы.

Pipeline:
Search
↓
Collect
↓
Normalize
↓
Deduplicate
↓
Enrich
↓
Store

Search
Поиск компаний через:
- search engines
- directories
- maps
- startup platforms

Collect
Скачивание страниц:
- company website
- directories
- company profiles

Normalize
Извлечение:
- name
- domain
- location
- description

Deduplication
Удаление дублей:
- domain match
- name similarity

Enrichment
Сканирование сайта:
- about
- contact
- services
- blog
- careers

Extract
Извлекаются:
- emails
- phones
- social links
- signals

## Уровень 5 — AI слой
ИИ используется для:
- query understanding
- company summary
- pain point detection
- opportunity detection

Модели:
- local LLM через Ollama

## Уровень 6 — Database
Основная база:
- PostgreSQL

Основные сущности:
- users
- companies
- contacts
- signals
- sources
- analysis
- lists
- exports
- scores

## Уровень 7 — Workers
Workers выполняют тяжёлые задачи.

Типы:
- crawler_worker
- parser_worker
- enrichment_worker
- analysis_worker
- export_worker

Очередь:
- Redis

## Полная архитектура
User
↓
Frontend
↓
Backend API
↓
Queue
↓
Workers
↓
Data Pipeline
↓
Database
↓
AI Service

