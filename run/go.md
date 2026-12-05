# каждый аргумент становится отдельной задачей для worker pool
go run ./cmd/textanalyzer "Hello world. Hello Go!" "Привет, мир! Привет."

# текст из stdin, показать топ-3 слова
echo "Go is simple. Go is fast! Is it fun? Yes." | go run ./cmd/textanalyzer -top 3

# 1 воркер и очередь на 1 место: видно, как отклоняется задача при полной очереди
go run ./cmd/textanalyzer -workers 1 -queue 1 a b c d e

# попытка обработать готовую задачу ещё раз: видно, как lifecycle её отклоняет
go run ./cmd/textanalyzer -reprocess "Process me once."

# ===== Checkpoint 3: HTTP-сервер =====
go run ./cmd/server -addr :8080

# создать задачу (202 + id)
curl -i -X POST localhost:8080/tasks -H 'Content-Type: application/json' -d '{"text":"Hello world. Hello Go!"}'

# получить задачу (200 / 404)
curl localhost:8080/tasks/task-1

# битый JSON (400) и пустой текст (422)
curl -i -X POST localhost:8080/tasks -d '{"text":'
curl -i -X POST localhost:8080/tasks -d '{"text":"   "}'

# полная очередь (503): 1 воркер, очередь на 1, очень короткий таймаут задачи не нужен
go run ./cmd/server -workers 1 -queue 1 -submit-timeout 10ms

# graceful shutdown: Ctrl+C в окне сервера (или kill -TERM <pid>)
