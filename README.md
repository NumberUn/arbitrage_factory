# Crypto Arbitrage Scout System

Автономная система для обнаружения пространственного арбитража между криптобиржами.

## Архитектура

```
┌─────────────────────────────────────────────────────┐
│                 AWS EC2 (Tokyo)                      │
│                 t3.small / ~$17/мес                   │
│                                                       │
│  ┌──────────┐  ┌──────────┐  ┌──────────────────┐    │
│  │ TimescaleDB │  │  Redis   │  │  Telegram Bot   │    │
│  │ (snapshots) │  │ (health) │  │  (commands)     │    │
│  └──────┬───┘  └────┬─────┘  └────────┬─────────┘    │
│         │           │                  │               │
│  ┌──────┴───────────┴──────────────────┴─────────┐    │
│  │              Go Parser                          │    │
│  │  ├── Binance WS ──→ CalcEffectiveTOB ──→ DB    │    │
│  │  ├── MEXC WS    ──→ CalcEffectiveTOB ──→ DB    │    │
│  │  └── ...        ──→ CalcEffectiveTOB ──→ DB    │    │
│  └──────────────────────────────────────────────┘    │
│                                                       │
│  ┌──────────────────────────────────────────────┐    │
│  │           Analyzer (cron 00:05 UTC)            │    │
│  │  Сверка стаканов → Арб-пары → Telegram отчёт  │    │
│  └──────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────┘
```

## Быстрый старт

### 1. Поднять инфраструктуру

```bash
# Terraform
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
# Заполнить: key_pair_name, allowed_ssh_cidrs
terraform init
terraform plan
terraform apply
```

### 2. Настроить сервер

```bash
# SSH на сервер
ssh -i ~/.ssh/arb-scout.pem ubuntu@<SERVER_IP>

# Клонировать репо
git clone <repo> /opt/arb-system
cd /opt/arb-system

# Настроить окружение
cp .env.example .env
nano .env  # заполнить POSTGRES_PASSWORD, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
```

### 3. Создать Telegram бота

1. Написать @BotFather → `/newbot` → получить токен
2. Написать боту любое сообщение
3. Получить chat_id: `curl https://api.telegram.org/bot<TOKEN>/getUpdates`
4. Заполнить в `.env`

### 4. Запустить

```bash
docker compose up -d
docker compose logs -f
```

### 5. Проверить

В Telegram боту: `/ping` → `🏓 pong`

## Telegram-команды

| Команда | Описание |
|---------|----------|
| `/ping` | Проверка связи |
| `/status` | Статус всех парсеров |
| `/exchanges` | Список бирж в базе |
| `/report` | Последний арб-отчёт |
| `/approve <slug>` | Одобрить биржу для парсинга |
| `/health` | Детальное здоровье парсеров |
| `/dbstats` | Статистика базы данных |

## Логика глубины стакана ($50 minimum)

Парсер НЕ просто берёт лучший bid/ask. Он углубляется в стакан:

```
Стакан:
  Bid: $100 × 0.1 BTC = $10   ← мало, копаем глубже
  Bid: $99  × 0.2 BTC = $19.8 ← ещё мало ($29.8)
  Bid: $98  × 0.5 BTC = $49   ← хватает ($78.8)
  
Результат: VWAP = $99.12, depth = $50.00, levels = 3
```

Это даёт реальную цену, по которой можно исполнить сделку на $50+.

## Мониторинг латентности

Каждый снапшот записывает:
- `latency_ms` — сетевой пинг до биржи (server_time - exchange_time)
- `internal_latency_us` — время обработки в микросекундах
- `latency_alert` — флаг, если обработка > 50мс

При 10+ алертах подряд → лог OPTIMIZATION NEEDED.

## Стоимость

| Ресурс | Цена/мес |
|--------|----------|
| EC2 t3.small (Tokyo) | ~$15 |
| EBS 30GB gp3 | ~$2.40 |
| Elastic IP | $0 (привязан) |
| Data transfer (оценка) | ~$1-2 |
| **Итого** | **~$18-20** |

Для масштабирования: переход на t3.medium ($30/мес) или c7g.medium (ARM, $22/мес).
