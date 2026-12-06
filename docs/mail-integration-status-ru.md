# Mail Terra: раздельный intake и доставка

Это кандидат исходного кода, **не развёрнутая конфигурация**. Пример
`examples/mail-schedule.example.json` выключен, scheduler не изменялся. Реальная
задержка IMAP, Gateway history, интеграция с живым trigger и запуск у оператора
не проверены. Код по умолчанию сохраняет владельца `legacy`.

По переданному main read-only результату существующее задание включено с периодом
900000 мс, запускает isolated turn и `tick --effects` через 19-секундный exec;
суммарный timeout turn — 720 секунд. Это факт, сообщённый main, а не повторное
чтение production в этой ветке. Полученные от main read-only excerpts ревизии `sha256:Gl3yAqogw-YSTev0hkj5VIUBDcCjVc8HqgAe37TpSVY` содержат trigger до проверки batch, финальную сборку message и completion wrapper. Trigger excerpt проверен с fake exec (quiet, fired, неверный batch); финальная сборка отдельно проверена на synthetic event. Wrapper проверен отдельным процессом, заменён только путь router на тестовый stub: argv, Unicode/escaping, невалидный batch/JSON и exit code. Отдельный router contract тест проверяет `--trigger-state-json`, `--result-json`, 32-hex batch и непустые topics. Это проверки excerpts, не испытание реального scheduler, summarizer, wrapper с production router или сквозной production-связки.

```mermaid
flowchart LR
  IMAP[IMAP: UIDVALIDITY + bounded UID window] --> Tick[отдельный tick: runtime.lock]
  Tick --> DB[(SQLite: cursor + mail + batches)]
  Tick -->|fire / batch| Consumer[существующий trigger и summarizer]
  Consumer -->|complete| DB
  DB --> Outbox[(effects + lifecycle + work)]
  Outbox -->|owner worker| Worker[worker: singleton, отдельный budget]
  Worker --> Context[context: token CAS]
  Worker --> Notify[notify / fallback: token CAS]
  Worker --> Errors[errors: error-delivery.lock]
  Worker --> Seen[Seen: lock + UID/FLAGS proof]
  Worker --> Work[authorized-work: work-delivery.lock]
```

**Shell-таймер одного `tick` недостаточен**: уже существующий потребитель trigger
должен обработать `fire`/`batch`, вызвать summarizer и передать результат в
`complete`. Пример JSON — схема для согласования двух запусков, а не готовая
инсталляция или доказательство того, что summarizer будет вызван.

## Владельцы и восстановление

`context_delivery_owner`, `notify_delivery_owner`, `aux_delivery_owner` в SQLite
по умолчанию `legacy`. Команды `context-owner`, `notify-owner`, `aux-owner`
передают владение только при свободных singleton/runtime и effect locks. Порядок
передачи: context → notify → aux; возврата — в обратном порядке. Смешивать старые
бинарники, не знающие эти права и locks, с новой версией нельзя.

В режиме worker legacy tick/dispatch не отправляет соответствующие context и
notify, а tick не обслуживает worker-owned error/Seen/work. Worker выбирает по
сохранённому кругу `delivery → errors → delivery → seen → delivery → work`;
переход записывается **до** работы, поэтому крах не удаляет pending-задание.
Это не обещание шестиминутной доставки: занятый или медленный worker пропускает
запуски, а его общий budget — 180 секунд. При всех трёх worker owners `tick`
имеет внутренний 16-секундный runtime alarm с запасом до существующего 19-секундного
exec; legacy tick использует deadline/checkpoints из объединённого main (18-секундный alarm и внутренний deadline на 2 секунды раньше при defaults). Это не гарантия внешнего cutoff при
неизмеренных import/startup, медленном storage или очистке после сигнала.
Worker ждёт runtime lock до 35 секунд,
чтобы одновременные минутные poll и worker не приводили к вечному `busy`. Один
некорректный destination получает 60-секундный preflight backoff и alert; другие
pending effects могут продолжать работу. Очереди Seen и work обходятся по кругу.

Context и notify получают durable intent с уникальным token; ACK записывается по
CAS и token. После crash/неизвестного результата worker-owned effect сохраняется
в `delivery_worker_uncertain`, не пересылается и не возвращается в pending через
`resolve --outcome not-sent`. При ошибке error-delivery lock даёт одному процессу
право отправки; незавершённый intent восстанавливается как `unknown`, ручной
`resolve-error --outcome not-sent` для unknown запрещён. Work использует отдельный
lock; прерванный handoff становится `unknown`, задача — `handoff_unknown`.
Все три auxiliary entrypoint проверяют владельца под своим lock; worker доказывает
владение singleton через открытый lock-дескриптор, для Seen этот дескриптор
наследуется дочерним процессом. Это механизм координации доверенных локальных
процессов, не защита от произвольной записи тем же Unix-пользователем.
При recovery worker создаёт deduplicated alert для своих unknown effects; очередь
alert может быть обработана позднее в соответствующем lane. Seen сериализован, но
безопасно повторяется только после повторной проверки
UIDVALIDITY/точного UID/FLAGS: операция добавления `\\Seen` идемпотентна.

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> inflight: durable intent и token/эксклюзивный lock
  inflight --> sent: положительный ACK владельца
  inflight --> unknown: crash / отсутствие ACK
  unknown --> sent: ручное положительное подтверждение
  note right of unknown: Автоматической повторной отправки нет
```

Gateway history reconciliation выключена: marker идентифицирует effect, а не
попытку после ABA; actual schema ещё не подтверждена. Fallback разрешён лишь при
доказанной недоступности route до intent и перепроверке pending identity. Quiet
hours остаются 10:00–23:59 Asia/Tbilisi. Неполная history или отсутствие marker
никогда не доказывает отсутствие отправки.

## Проверки на изолированных данных

```sh
MAIL_ROUTER_TEST_SCRATCH=/dev/shm PYTHONDONTWRITEBYTECODE=1 python3 scripts/check.py
MAIL_ROUTER_TEST_SCRATCH=/dev/shm PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_delivery_process.py
MAIL_ROUTER_TEST_SCRATCH=/dev/shm MAIL_ROUTER_MIGRATION_BASE=7d727f1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_migration_contract.py
node scripts/test-mail-trigger-result.mjs
MAIL_ROUTER_TEST_SCRATCH=/dev/shm PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_saved_completion_contract.py
```

Первая команда проверяет manifest, import closure и весь offline suite под audit
запретом сети/subprocess; вторая отдельно запускает процессы и fake transports с
SIGKILL на границах. `/dev/shm` содержит только временные синтетические данные;
source и manifest читаются из текущего checkout. Process тест запускает cold
synthetic `tick --effects` с fake snapshot и подтверждает soft timeout и reaping;
отдельный process тест действительно ждёт 60 секунд между двумя synthetic tick,
пока fake Gateway заблокирован, и проверяет singleton/overlap. Virtual schedule
дополнительно моделирует skip; ни один тест не запускает реальный scheduler.
Контрактный тест проверяет synthetic `fire`/`batch`, JSON completion, повтор base64 completion и `NO_REPLY`; отдельный process тест запускает excerpt wrapper со stub router. Они не запускают реальный summarizer или production wrapper в его окружении. Миграционный тест использует реальные
исходники локального baseline `7d727f1710c53059700884a52bdccf09bc459316` через
`git show` (зависимости загружаются из текущего дерева) и только synthetic SQLite backup-копии трёх баз. Для него этот commit
должен присутствовать в локальной Git history. Оригиналы synthetic DB хешируются
до и после. Тесты не проверяют реальный IMAP/Gateway, реальные данные, фактическую
длительность минутного job или внешний trigger.

## План оператора — не выполнялся и требует отдельного разрешения

1. Зафиксировать конкретный source/HEAD, версию всех процессов и mapping к service;
   снять backup всех SQLite (включая WAL через SQLite backup API), spool, cursor и
   receipts. Проверить integrity и восстановление на изолированной копии. Не
   смешивать копию с доверенным writable store других задач.
2. Остановить старые инициаторы и подтвердить завершение их процессов **и возможных
   удалённых RPC**, разобрать `inflight`/`unknown`; process lock не является
   доказательством удалённой quiescence. Не запускать новую версию рядом со старой.
3. Для согласованных `STATE` и `ROUTES`, на подготовленной копии сначала проверить:

   ```sh
   python3 tools/agent_mail_router.py --state-dir "$STATE" --routes "$ROUTES" context-owner --owner worker
   python3 tools/agent_mail_router.py --state-dir "$STATE" --routes "$ROUTES" notify-owner --owner worker
   python3 tools/agent_mail_router.py --state-dir "$STATE" --routes "$ROUTES" aux-owner --owner worker
   ```

   Протестировать реальный consumer `fire`/`batch`, отдельный supervised worker,
   quiet hours, alert и catch-up. Только затем оператор отдельно оценивает/включает
   scheduler. Scheduler должен обеспечить `overlap=skip`, сохранить и обработать
   tick result; worker с `status=busy` возвращает exit 1, это не доказательство
   успеха доставки. Один пропущенный busy-run не доказывает потерю работы.
4. Rollback: остановить новые инициаторы; подтвердить завершение RPC; сохранить
   актуальные DB/claims/uncertain и receipts. Для брошенных worker claims с ещё
   выбранным worker owner возможен **без отправки** `python3
   tools/agent_mail_delivery_worker.py --state-dir "$STATE" --recover-only`.
   Затем вернуть owners в порядке `aux-owner`, `notify-owner`, `context-owner` с
   `--owner legacy`. Последний переход запрещён при любом worker-origin `unknown`
   и при любом `unknown` context: старый binary может ошибочно принять marker
   предыдущей попытки. Нужны реальные положительные receipts либо отдельно
   согласованный безопасный план; фиктивный receipt не является разрешением.
   Не сбрасывать `unknown` в `pending` и не откатывать код до
   старого бинарника, пока его recovery/ownership семантика не проверена на копии.
   Ошибки/work, оставшиеся `inflight` после SIGKILL, требуют recovery новой версией
   под соответствующим lock и сверки состояния до возврата старого бинарника.

## Сведение с main

Кандидат включает semantic-routing и report-only ограничения из main; отдельный semantic worker сохраняет собственный протокол и не был проверен на реальном Gateway одновременно с delivery worker. Полные offline tests и отдельные процессные тесты используют mock transport. Настоящая интеграция consumer/scheduler и задержки live IMAP/Gateway не подтверждены. Не запускать старые бинарники вместе с worker-owner.
