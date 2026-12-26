# HTTP/1.1 fixed-v1

本 crate 实现《UrProxy 技术设计：让一次完成事件对应一份仍然有效的资源》§4、§8 的阶段 1A。库不持有 FD、不 dial、不选上游，也不驱动时钟。下述接口供阶段 2 的 worker 接入；本阶段没有可对外提供服务的代理进程。

1. 用两端独立的 `HeadBuffer`，给每个方向传入预留的 scratch、`Peer` 和 `HeadBudget`。每次 `push` 只传新收到的片段；扫描保存跨片段 CR/LF 和行计数，只复制本头，返回当前片段消费的字节数。头大小含终止 CRLFCRLF，单行上限不含 CRLF，字段数不含首行。输入正好用尽字节额度但头尚未完成，就已不能补齐。拒绝后关闭该连接。完整且连续的输入也可直接使用下一步，不必复制。
2. `WireHead::{request,response}` 借用连续输入和调用方按上限准备的 `Header` 描述符，返回未完整、错误或经过验证的视图。`Http1` 同时实现阶段 0 的 `HeadDecoder`。分片时不要每次重喂从第一个字节开始的前缀。请求只接受 GET、HEAD、POST 的 HTTP/1.1 origin-form；不解析/重编码百分号转义，不支持分块、隧道、协议升级、Expect、1xx、中间响应。不做任意目标解析或 DNS。Host 限定为 DNS 型 ASCII 名/IPv4，或括号 IPv6，含可选十进制 16 位端口；不支持用户信息、IPvFuture、zone ID 或百分号编码的 reg-name。204 不接受 CL；HEAD/304 上合法的描述性 CL 可大于实际体的上限。非 HEAD 的 205 要求显式 CL: 0。
3. `write_forward` 在调用者的输出区重写完整头，保留已验证 Host（仅供固定上游虚拟主机使用，不是网络目的地址）、规范 CL 和端到端字段，去掉逐跳字段、Connection 点名项、未受信的 Forwarded/X-Forwarded-*/X-Real-IP，追加 Via。最多 16 个 Connection 选项，常量界使每字段匹配有上界；点名 Host/CL/Transfer-Encoding 一律拒绝。发送前必须成功取得返回切片；空间不足时 scratch 可能已部分写入，不能发送。输入、输出预算分开，重写可能增长。两端是否关闭独立决定；关闭定界响应不向下游承诺复用。原因短语不是语义字段，输出使用空原因短语。
4. `BodyReader::take` 只返回原 lease 的借用前缀，不聚合或搬运体；`eof` 是独立事件（空输入不表示 EOF）。固定长度在边界停读，关闭定界体按累计额度拒绝超限。阶段 0 的 `HeadDecoder::body_prefix` 仅描述一块 lease 的局部边界，不能用它代替跨 lease 的 `BodyReader` 记账。固定请求后的有界后缀由 worker 暂存，前一响应的最后 send 完成才开始下一笔；上游响应后的意外后缀不是下一响应，禁止回池。短写只推进在途 lease 的实际偏移。
5. `Reuse::decide` 基于 worker 已确认的读完、写完、早返回、中止、上游额外字节等事实；相关 socket 若未收齐最终完成、半关闭或仍有活动操作，worker 不得复用。早返回时 worker 停止后续上传；已入内核的操作仍需等到完成再回收，客户端请求未读尽时还须关闭客户端。数据已提交下游时 `FailureReply` 不再生成第二个响应。超时判定、不确定发送后的禁重试和连接池交接由阶段 2 驱动，不是本 crate 的隐式动作。

验收：`cargo test -p urproxy-http1 --locked`。请求按所有切分点、响应逐字节输入，断言重写的实际字节而非仅看状态码；另覆盖头/行/字段与体上限、无体和关闭定界、短写、两次有不同响应序号的顺序交换及两端复用决策。
