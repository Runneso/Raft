# HM7: in-memory KV-хранилище поверх Raft

Реплицируемое key-value хранилище поверх кластера Raft из 5 узлов. Узлы сами выбирают лидера и
поддерживают согласованный журнал команд, переживающий падения процессов. Клиент отправляет
`put key value` и `get key`; каждая запись проходит через реплицируемый журнал Raft.

Реализация следует псевдокоду Raft из лекций (Candidate-роль, term как эпоха лидерства, `logOk`,
up-to-date check, commit по большинству с оговоркой про term). Сторонние реализации Raft не используются.

## Архитектура

В системе два типа процессов.

- **Node** (`cmd/node`) - узел Raft и реплика KV-хранилища. Запускается 5 экземпляров (n1..n5), каждый со
  своим `--data-dir/<id>/`. Узлы общаются только друг с другом (RequestVote, AppendEntries) и принимают
  команды от CLI.
- **CLI** (`cmd/cli`) - отдельный процесс: точка входа для клиента и наблюдатель. В консенсусе не участвует
  и координатором не является.

Каждый узел построен как один event-loop (модель актора): всё состояние узла принадлежит одной горутине и
меняется строго последовательно через `select` по событиям (входящие RPC, таймер выборов, тик heartbeat).
За счёт этого нет гонок данных по конструкции и нет дедлоков (петля не держит блокировок во время сетевых
вызовов). Сетевые отправки идут асинхронно через per-peer sender-горутины; единственная блокировка петли -
`fsync`, который по протоколу и так обязан произойти до ответа.

```
cmd/node        точка входа узла (флаги, сборка зависимостей, запуск петли)
cmd/cli         точка входа CLI (REPL)
internal/raft   ядро: node.go (петля, роли, правило term), election.go, replication.go,
                timers.go, statemachine.go, client.go, admin.go
internal/storage   DurableState (интерфейс) + FileStore (файлы) + MemStore (тесты)
internal/protocol  модели сообщений и доменные типы (LogEntry)
internal/transport TCP-сервер (приём) и per-peer sender (отправка, reconnect, delay)
internal/cluster   загрузка peers.json
internal/cli       команды и сетевой клиент CLI
pkg/logx           обёртка над slog
benchmark          нагрузочный харнесс (Python) и графики
```

Зависимости от инфраструктуры (журнал, сеть) спрятаны за интерфейсами: ядро работает с `DurableState`, а не
с файлами напрямую, поэтому в тестах файловый слой подменяется на in-memory.

## Сборка и запуск

Требуется Go 1.26+.

```powershell
go build -o node.exe ./cmd/node
go build -o cli.exe ./cmd/cli
```

Таблица кластера `peers.json` фиксирована и одинакова у всех (id, host, port, dataDir). Запуск 5 узлов,
каждый в своём терминале:

```powershell
.\node.exe --id n1 --port 9001 --data-dir data --cluster peers.json
.\node.exe --id n2 --port 9002 --data-dir data --cluster peers.json
.\node.exe --id n3 --port 9003 --data-dir data --cluster peers.json
.\node.exe --id n4 --port 9004 --data-dir data --cluster peers.json
.\node.exe --id n5 --port 9005 --data-dir data --cluster peers.json
```

Флаги узла:

- `--id` - идентификатор узла (n1..n5);
- `--port` - TCP-порт;
- `--data-dir` - каталог данных; узел хранит состояние в `<data-dir>/<id>/`;
- `--cluster` - путь к `peers.json` (peer-таблица; узел берёт всех, кроме себя);
- `--fsync on|off` - режим durability (по умолчанию on); off используется только в бенчмарке части C;
- `--election-min`, `--election-max` - диапазон случайного election timeout в мс (по умолчанию 150 и 300);
- `--v` - подробное (DEBUG) логирование: дополнительно печатает каждый RPC (RequestVote, AppendEntries/heartbeat и их ответы).

CLI (отдельный терминал). `--node-bin` нужен команде `startNode`, чтобы поднимать процесс узла заново:

```powershell
.\cli.exe --cluster peers.json --node-bin .\node.exe
```

## Persistent state и инварианты записи на диск

На диске у каждого узла в `<data-dir>/<id>/`:

- `meta.json` - `currentTerm` и `votedFor` (перезаписывается целиком, меняется редко);
- `log.jsonl` - журнал команд, по одной `LogEntry {term, command}` на строку (append-only; при усечении
  конфликтующего хвоста файл переписывается до нужной длины).

`kv`, `commitIndex`, `lastApplied` на диск не пишутся. Они производны от committed-префикса журнала и
восстанавливаются: применяя `log[lastApplied..commitIndex-1]` по порядку, узел детерминированно получает `kv`.

Все индексы (`commitIndex`, `lastApplied`, `prefixLen`, `lastLogIndex`, `ack`, `sentLength`, `ackedLength`) -
это длины (количество записей), а не 0-базовые индексы. `commitIndex = 3` означает, что зафиксированы
`log[0]`, `log[1]`, `log[2]`.

Инварианты log-before-reply (обеспечиваются тем, что запись на диск делается синхронно в петле до постановки
ответа в очередь отправки):

1. `currentTerm`/`votedFor` записаны на диск до отправки ответа на RequestVote и любого ответа, меняющего term
   (иначе после рестарта узел мог бы проголосовать дважды в одном term).
2. Follower записывает `suffix` (и усечение) в журнал до отправки `success=true`.
3. Лидер записывает новую запись в журнал до рассылки AppendEntries.

Режим `--fsync on` вызывает `File.Sync()` после каждой записи журнала и обновления `meta` (до соответствующего
сетевого действия). Режим `off` пропускает `Sync()` и небезопасен после краша ОС; он нужен только для оценки
стоимости durability в бенчмарке.

**Восстановление** срабатывает при рестарте процесса с тем же `--data-dir`: узел читает `currentTerm`,
`votedFor`, `log[]` с диска, ставит `role := FOLLOWER`, `commitIndex := 0`, `lastApplied := 0`, `kv := {}` и
догоняет committed-префикс от лидера через AppendEntries.

## Сетевой протокол

Транспорт - TCP, формат - JSON Lines (один JSON на строку, завершается `\n`). Тип сообщения определяется
полем `type`.

Сообщения консенсуса (узел - узел):

```json
{"type":"REQUEST_VOTE","term":3,"candidateId":"n4","lastLogIndex":47,"lastLogTerm":2}
{"type":"REQUEST_VOTE_RESP","nodeId":"n2","term":3,"voteGranted":true}
{"type":"APPEND_ENTRIES","term":3,"leaderId":"n1","prefixLen":4,"prefixTerm":3,"leaderCommit":4,"suffix":[{"term":3,"command":"put x 8"}]}
{"type":"APPEND_ENTRIES_RESP","nodeId":"n2","term":3,"ack":5,"success":true}
```

Соответствие оригинальным именам Raft: `prefixLen` это prevLogIndex, `prefixTerm` это prevLogTerm,
`suffix` это entries, `leaderCommit` это leaderCommit. Пустой `suffix` означает heartbeat.

Клиентские и админские сообщения (CLI - узел): `CLIENT_PUT`, `CLIENT_GET`, `LEADER_QUERY`, `STATUS_QUERY`,
`LOG_DUMP`, `KILL`, `SET_PARTITION`, `HEAL`, `SET_DELAY`, `SET_ELECTION_TIMEOUT`. У клиентского запроса есть
`requestId` и `type`; ответ содержит `requestId`, `status` (`OK|ERROR`), при `OK` - `value` (для GET) или
подтверждение коммита (для PUT). Коды ошибок: `NOT_LEADER` (с полем `leaderHint`), `NO_LEADER`, `TIMEOUT`,
`BAD_REQUEST`, `UNKNOWN_NODE`. На все сетевые вызовы стоят таймауты.

## Роли и алгоритм

Узел стартует как Follower. Term - это логические часы Raft; первым в любом RPC проверяется правило term:
если входящий term больше текущего, узел обновляет `currentTerm`, сбрасывает `votedFor` и становится Follower
(с записью на диск); если меньше - запрос отклоняется со своим `currentTerm`.

- **Leader Election.** По истечении случайного election timeout follower становится Candidate, инкрементирует
  term, голосует за себя и рассылает RequestVote с `lastLogIndex`/`lastLogTerm`. Получатель отдаёт голос,
  если term кандидата не меньше своего, в этом term он ещё не голосовал, и журнал кандидата не хуже своего
  (up-to-date check). Набрав большинство (>= 3 из 5), кандидат становится лидером и немедленно шлёт heartbeat.
  Heartbeat шлётся каждые 50 мс и сбрасывает таймеры follower'ов. Split vote приводит к новому term.
- **Log Replication.** Лидер дописывает команду клиента в журнал и реплицирует через `ReplicateLog`:
  отправляет `prefixLen = sentLength[follower]`, `suffix = log[prefixLen:]`. Follower проверяет
  `logOk = (длина журнала >= prefixLen) и (prefixLen = 0 или term на позиции prefixLen-1 совпадает с
  prefixTerm)`. При успехе он усекает конфликтующий хвост, дописывает `suffix` и применяет committed-префикс
  к `kv`. Лидер по `success=false` делает backtrack (уменьшает `sentLength` на 1 и повторяет).
- **Commit с оговоркой про term.** Лидер фиксирует длину `len`, если её подтвердило большинство
  (`ackedLength >= len` у >= 3 узлов) и запись на границе создана в его текущем term. Запись из старого term
  фиксируется только транзитом - вместе с последующей записью текущего term. Это сохраняет согласованность
  при смене лидеров. Новый лидер всегда содержит все committed-записи (следствие up-to-date check), поэтому
  журнал реплицируется только сверху вниз.

## Семантика get

По умолчанию читаем с лидера: `get` обслуживает лидер из применённого `kv` (после `lastApplied`). Follower на
`get` отвечает `NOT_LEADER` с подсказкой лидера. CLI находит лидера с наибольшим term и направляет ему `put` и
`get`, повторяя запрос при `NOT_LEADER`. Это осознанный trade-off: чтение не требует дополнительного round-trip
кворума, но не является строго линеаризуемым относительно момента ответа.

## Логи и наблюдаемость

Логи структурированные (slog, у каждого узла поле `node=<id>`). На уровне INFO виден ход консенсуса:
`start election` (term), `vote` и `recv vote` (голоса и набор кворума), `became leader`,
`stepped down to follower`, `following leader`, `replicate` и `recv append_entries` (репликация записей),
`log truncated` / `appended entries`, `commit advanced` (продвижение commitIndex), `client put`, а также
`partition set` / `partition healed` / `delay set`. С флагом `--v` дополнительно печатается полный обмен RPC
на уровне DEBUG: `send/recv request_vote`, `send/recv heartbeat`, `recv append_resp`, `backtrack`. Таким
образом в логах в любой момент видны текущий term, роль узла, отправленные и полученные RPC и продвижение
commitIndex.

## Команды CLI

- `put <key> <value>` - запись через Raft;
- `get <key>` - чтение с лидера;
- `leader` - кто считает себя лидером и в каком term;
- `status` - таблица по всем узлам: nodeId, role, currentTerm, commitIndex, logLength;
- `logDump [--node <id>]` - журнал узла (index, term, command);
- `killNode <id>` - узел делает `os.Exit` (данные на диске сохраняются);
- `startNode <id>` - заново запустить процесс узла с тем же `--data-dir`;
- `partition <g1ids> <g2ids>` - сетевое разделение (группы перестают отвечать друг другу);
- `healPartition` - снять разделение;
- `setDelay <id> <ms>` - добавить задержку на исходящие RPC узла;
- `setElectionTimeout <minMs> <maxMs>` - сменить диапазон выборов;
- `bench --puts <N> --threads <T> [--read-ratio <r>]` - быстрая встроенная нагрузка.

## Инъекция отказов

`partition` рассылает узлам `SET_PARTITION` со списком заблокированных пиров; узел молча отбрасывает входящие
и исходящие сообщения к ним (разделение симметрично). `healPartition` очищает списки. `setDelay` добавляет
sleep в per-peer sender и открывает окно для расходящегося журнала. `killNode`/`startNode` воспроизводят
реальный жизненный цикл процесса с восстановлением из журнала.

## Бенчмарки

Нагрузочный харнесс и графики - в каталоге `benchmarks/` (Python, asyncio). Прогон всех сценариев:

```powershell
python -m pip install matplotlib
.\benchmarks\run.ps1
python benchmarks\plot.py
```

Результаты - в `benchmarks/results.csv`, графики - в `benchmarks/figures/`, разбор - в `report.md`.

Демонстрационные сценарии (нормальная работа, падение лидера, разделение кворума, расходящийся журнал,
параллель с Paxos) с копируемыми командами - в `demo-scenario.md`.
