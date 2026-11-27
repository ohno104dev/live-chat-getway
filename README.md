# Livechat Gateway

## 啟動

複製 `.toml.example` 為 `dev.toml`，填入共享的 WebSocket Token secret 與 Redis Cluster 節點，再執行：

```sh
go run . -mode dev
```

`consul.url` 有設定時會註冊服務，正常關機時解除註冊。

## 結構

- `main.go`：設定、依賴建立、HTTP / Redis bus 啟動與關機。
- `internal/gateway`：連線管理、WebSocket、Redis 訊息批次分送與 HTTP handlers；以檔案區分責任，共用同一組領域型別。
- `internal/redis`、`internal/consul`：外部服務介面。
- `internal/token`：短效 Token 簽署與驗證。
- `internal/config`：TOML 設定。

## 路由與協定

- `GET /health`：存活檢查。
- `GET /ws?token=...`：使用 `token.TokenService` 產生的 Token 建立連線，每位使用者只允許一條連線。
- `POST /internal/rooms`：`{"user_id":"u1","room_id":"r1"}`；加入房間後先送歷史，再送即時訊息。此路由應僅對可信任的內部服務開放，目前沒有應用層驗證。

Token 沿用原有的 user_id / user_name 格式；不包含 device 或初始 room。連線後由內部服務呼叫房間 API。伺服器送出 `{"room_id":"r1","messages":[...]}`，每則訊息包含 user_id、user_name、room_id、content、timestamp。

目前 Origin 設定允許同源與 localhost 開發環境；正式環境請於 `connection.go` 設定實際前端來源。Redis 註冊紀錄尚無租約 TTL，程序遭強制終止後可能需要清理殘留紀錄。歷史與即時訊息以完整內容排除重複；若需嚴格辨識相同內容的不同事件，應由訊息生產端提供唯一 ID。

## 驗證

```sh
go test ./...
go vet ./...
go test -race ./internal/gateway
# 需要允許本機 TCP listener 的 WebSocket 整合測試
go test -tags integration ./internal/gateway
```

程式使用 `context.AfterFunc`、`sync.WaitGroup.Go` 與 `slices` iterator；請使用 go.mod 指定的 Go 工具鏈。
