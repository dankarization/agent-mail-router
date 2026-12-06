# Mail Terra: статус интеграции (не готово к включению)

Это частичный кандидат: отдельный worker обслуживает context, а полный lifecycle
notify/error/Seen/authorized-work не отделён от tick. Поэтому не следует включать
worker или интервал в минуту в production. Scheduler и live-конфигурация не менялись.

```mermaid
flowchart LR
    IMAP[Синтетический / реальный IMAP] --> Tick[тик: runtime.lock]
    Tick --> DB[(SQLite: cursor и эффекты)]
    Tick --> Batch[batch для summarizer]
    Tick --> Legacy[legacy notify / errors / Seen / work]
    DB -->|owner=worker, token/CAS| CW[context worker: отдельный budget]
    CW -->|только доказанная недоступность| Fallback[существующий fallback notify]
```

В базе `context_delivery_owner` по умолчанию `legacy`. Переключение тестовой базы
`context-owner --owner worker` берёт сначала singleton lock worker, затем runtime
lock и запрещает переход при незавершённых claims. В worker-режиме legacy tick и
`dispatch` не выбирают context и не выполняют его history reconciliation; worker
не выполняет claim в legacy-режиме. Это требует **одинаковой новой версии** всех
процессов: старый бинарник не знает про owner. Даже после завершения worker RPC
может иметь неопределённый исход на стороне Gateway.

`Store.__init__` не меняет живой worker claim. При потере ACK/restart создаётся
долговечная запись `delivery_worker_uncertain`: ни legacy history, ни команда
`resolve --outcome not-sent` не возвращают такой эффект в повторную отправку.
История worker отключена, поскольку имеющийся marker не различает попытки, а
реальная schema Gateway не подтверждена. Положительный ACK принимается только
при совпадении текущего token. Fallback возможен только при подтверждённой
недоступности маршрута до intent; неполный ответ Gateway не является таким доказательством.

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> inflight: intent и token
    inflight --> sent: ACK того же token
    inflight --> unknown: crash или неопределённый ACK
    unknown --> sent: ручное положительное подтверждение
    note right of unknown: Автоматического повтора нет
```

## Осталось до выпуска

- Выделить и проверить владельцев notify, error dispatch, Seen и authorized-work:
  сейчас `tick --effects` может удерживать runtime lock во время сетевого вызова.
  Переключение на intake-only tick без сервиса этих владельцев потеряет liveness.
- Проверить границы crash и ABA для всех этих владельцев; процессные тесты ниже
  покрывают только context, fake Gateway и synthetic tick.
- Проверить задержку и overlap на реальном read-only источнике при отдельном
  согласовании; тестовый overlap не подтверждает пригодность интервала 60 секунд.
- Проверить миграцию, deploy и rollback на отдельной копии состояния до выпуска.

## Оператор и проверка

Развёртывание не разрешено и не предлагается. Откат будущей инсталляции должен
сначала остановить старых и новых отправителей и установить quiescence транспорта,
сохранить SQLite и таблицы claims/uncertain; `unknown` нельзя сбрасывать в pending.
Само снятие process lock не доказывает отсутствия позднего выполнения RPC на Gateway.

Изолированные локальные проверки без сети и production:

```sh
MAIL_ROUTER_TEST_SCRATCH=/dev/shm PYTHONDONTWRITEBYTECODE=1 python3 scripts/check.py
MAIL_ROUTER_TEST_SCRATCH=/dev/shm PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_delivery_process.py
```

Test scratch содержит только синтетические фикстуры и удаляется `TemporaryDirectory`;
source, manifest и audit guard при этом остаются привязаны к текущему checkout.
