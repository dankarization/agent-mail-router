# Mail Terra: статус интеграции (не готово к включению)

Это частичный кандидат исходного кода. Раздельный lifecycle не реализован;
интервал в одну минуту не подтверждён. Worker нельзя запускать параллельно с
существующим router или считать заменой `tick --effects`.

```mermaid
flowchart LR
    IMAP[IMAP snapshot] -->|ограниченное окно UID| Tick[tick: runtime.lock]
    Tick --> DB[(mail.sqlite3)]
    Tick --> Batch[batch для summarizer]
    Tick --> Legacy[существующие delivery, error, Seen, work]
    Worker[экспериментальный context worker] -. не включать .-> DB
```

`Store.__init__` больше не меняет `inflight` в `unknown`, если существует
worker claim; отдельный owner восстанавливает свой claim под singleton lock.
Это не завершает интеграцию: токен в worker не защищает от независимого старого
отправителя. Прямой `dispatch` и `tick --effects` пока выбирают context наряду
с notify. Ручной `not-sent` при ещё исполняющемся RPC может вызвать дубликат.
До доказанной остановки прежнего транспорта неизвестный исход не повторяется.

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> inflight: durable intent + token
    inflight --> sent: положительный ACK того же claim
    inflight --> unknown: неопределённость / crash
    unknown --> sent: только проверенное положительное подтверждение
    unknown --> pending: только доказанное отсутствие отправки и quiescence
```

## Что нужно до выпуска

1. Единые owner/fencing и CAS для каждого context claim, recovery только после
   доказательства отсутствия владельца; учесть `Store.__init__`, старый `dispatch`,
   ABA и запоздавший ACK. История в worker отключена: маркер идентифицирует
   effect, но не попытку; schema Gateway не проверена. Отсутствие маркера не
   является доказательством отсутствия отправки.
2. Явно сохранить владельцев notify, fallback, error dispatch, Seen и
   authorized-work; доказать их liveness после разделения. Поллинг не должен
   ждать сетевой доставки под общим lock.
3. Изолированные процессные crash-тесты на границах intent/RPC/ACK/commit,
   одновременные workers, медленный Gateway, новое письмо при заблокированной
   доставке и рестарт. Проверить overlap и фактические бюджеты до выбора интервала.
4. Полный offline gate/manifest и review; read-only проверка реального источника
   только после отдельной оценки безопасности и доступа.

## Оператор и откат

Этот кандидат не является инструкцией к развёртыванию: scheduler, config,
credentials и production не изменялись. Для локальной проверки использовать
`PYTHONDONTWRITEBYTECODE=1 python3 scripts/check.py`; процессные проверки —
`PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_delivery_process.py`; отдельные новые тесты —
`MAIL_ROUTER_CONFIG="$PWD/examples/settings.example.json" PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests -p 'test_agent_mail_*.py' -v`.
При будущем отключении worker сначала доказать завершение его процесса и всех
возможных RPC, сохранить SQLite, журнал claims и состояния `unknown`; не сбрасывать
их в `pending`. Конкретная процедура rollout/rollback должна быть проверена вместе
с итоговым lifecycle и отдельно согласована владельцем production.
