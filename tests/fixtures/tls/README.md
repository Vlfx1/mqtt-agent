# tests/fixtures/tls —— 批31 静态 TLS 测试夹具

**仅限本地单元测试/矩阵自签测试使用，绝非生产凭据。**

- 生成时间：2026-12-08；有效期 30 年（`notAfter` 2056-11-30）。
- `ca.crt`：测试自签 CA（`CN=mqtt-agent test CA`）。
- `srv.crt` / `srv.key`：broker 测试证书，SAN = `DNS:localhost` + `IP:127.0.0.1`。
- `srv-hostonly.crt` / `srv-hostonly.key`：故意只带 `DNS:localhost` 的负向夹具，
  用于「错主机名必拒」红锚（用 `wss://127.0.0.1` 连接时 SAN 不含 IP）。
- `cli.crt` / `cli.key`：mTLS 客户端证书（`extendedKeyUsage=clientAuth`）。
- `wrong-ca.crt`：无关自签 CA，用于错 CA / 未配 CA 的拒绝红锚。
- `ca.key` / `wrong-ca.key`：仅为夹具维护与再生成保留；测试代码不得使用。

**红线**：这些文件不含任何真实域名/IP/服务器凭据；不得把它们用于生产连接，
也不得把生产证书/私钥复制进本目录。测试 broker 只监听 `127.0.0.1` 临时端口。
