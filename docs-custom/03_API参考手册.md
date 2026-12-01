# API 参考手册

> Headless SDK 完整 API 参考。使用指南见 [02_HeadlessSDK使用指南.md](./02_HeadlessSDK使用指南.md)。

## 协议层

Headless SDK 支持两种传输层，命令/响应格式完全相同。

| 模式 | 传输 | 启动参数 |
|------|------|---------|
| WebSocket | `ws://127.0.0.1:9528/ws` | `--port 9528` |
| 管道 | stdin/stdout（每行 JSON） | `--pipe` |

### 命令格式

请求 JSON: `{"id": 1, "cmd": "connect", "...": "..."}`（一行一个，`\n` 结尾）
响应 JSON: `{"id": 1, "ok": true}`（一行一个，截图前先写二进制帧）

### connect — 连接

连接在后台异步完成，命令返回仅表示已受理，实际连接结果通过事件推送。

```json
{"cmd": "connect", "peer_id": "123456789", "password": "xxx"}
// → {"id":1, "ok":true, "state":"connecting"}
```

| 参数 | 类型 | 必填 | 说明 |
|------|------|------|------|
| peer_id | str | ✅ | 远程机器 RustDesk ID |
| password | str | ❌ | 连接密码 |

Headless 登录即按 **5 fps** 出画（给脚本截图用），不写 `peers/<id>.toml`，不影响正式版下次连接。Python 不必再发 `set_fps`。质量仍用该 ID 原有设置。

### disconnect — 断开

```json
{"cmd": "disconnect"}
```

### status — 查询连接状态

```json
{"cmd": "status"}
// → {"id":2, "ok":true, "connected":true, "has_session":true, "has_frame":true,
//     "peer_id":"123456789", "direct":false, "secured":true, "stream":"Relay"}
```

| 字段 | 含义 |
|------|------|
| `connected` | 登录成功、会话仍在。第一帧到达后仍为 true |
| `has_session` | 已 `connect` 且 io_loop 还在，**不等于**已出画 |
| `has_frame` | 当前会话已有解码帧，截图才会带二进制 |
| `peer_id` | 当前目标 ID，断开后为空 |
| `direct` | 是否直连 |
| `stream` | `"TCP"` / `"Relay"` / `"UDP"` 等，未连通时为空 |

截图请等 `has_frame=true`，不要等 `has_session`，也不要发 `set_quality` 才开始出画。`connect` 已经会开视频。

### ping — 心跳

```json
{"cmd": "ping"}
// → {"id":2, "ok":true}
```

### get_id — 获取本机 ID

```json
{"cmd": "get_id"}
// → {"id":3, "ok":true, "peer_id":"37513141"}
```

### set_id — 修改本机 ID

新 ID 在下次重启后生效。

```json
{"cmd": "set_id", "peer_id": "MyCustomId"}
{"cmd": "set_id", "peer_id": "MyCustomId", "check_server": true}
```

### screenshot — 截图

```json
{"cmd": "screenshot"}
```

响应: `{"ok":true, "has_frame":true, "w":1920, "h":1080, "format":"abgr", "stride":7680, "fmt_code":0}`

### mouse — 鼠标

`click` / `down` / `up` 在**当前光标位置**按下或抬起，**忽略** `x`/`y`。要点指定位置，先 `move_to` 再 `click`。

```json
{"cmd": "mouse", "action": "move_to", "x": 500, "y": 300}
{"cmd": "mouse", "action": "click", "button": "left"}
```

| action | 说明 | 需要 x/y |
|--------|------|----------|
| move_to | 移动光标到绝对坐标 | ✅ |
| move_relative | 相对移动 (dx,dy) | ✅ |
| click | 当前位置点击（不移动） | ❌ |
| down / up | 当前位置按下/释放（不移动） | ❌ |
| scroll | 滚轮 | dy |

button: `"left"` / `"right"` / `"middle"` / `"back"` / `"forward"`

### keyboard — 键盘

```json
{"cmd": "keyboard", "action": "key_click", "key": "Enter"}
```

action: `key_down` / `key_up` / `key_click`

### key_sequence — 按键序列（推荐）

Map 模式，直接发扫描码，避免修饰键冲突。

```json
{
  "cmd": "key_sequence",
  "keys_seq": [
    {"action": "key_down", "key": "MetaLeft", "delay_ms": 50},
    {"action": "key_click", "key": "2"},
    {"action": "wait", "delay_ms": 200},
    {"action": "key_click", "key": "2"},
    {"action": "key_up", "key": "MetaLeft"}
  ]
}
```

| action | 说明 | 需要 key |
|--------|------|----------|
| key_down | 按下 | ✅ |
| key_up | 释放 | ✅ |
| key_click | 按下→100ms→释放 | ✅ |
| wait | 等待 N ms | ❌ |

`delay_ms`：这一步发出后再等这么久。不传或传 `0` 时：`key_down` 默认 40ms，`key_up` 默认 30ms，`key_click` 松开后再等 50ms，`wait` 默认 100ms。写不了真正的 0。

`key_click` 的按住时长固定 **100ms**，没有 `hold_ms`。要自定义按住或叠键，用 `key_down` / `key_up`。同 tick 的 down/up 请排好序（建议先 down 后 up），中间不要用 `delay_ms: 0`，用 `1` 或更大。

`key_sequence` 在 `delay_ms` 睡眠期间占住管道，下一条命令（包括 `screenshot` 和停止）要等整段结束。可中断的长按或叠键序列用下面的后台命令。

### key_hold_bg_start / key_hold_bg_stop — 后台长按

只接受 **Windows 被控端**。控制端在 Windows、Linux、macOS 上都可以。被控端是 Linux / macOS、还没连上、或还没收到对端平台时，启动返回错误，不按下。`interval_ms` 为 0 也返回错误。

启动命令先发一次 `key_down`，然后马上返回。重复按下在后台任务里：先等 `initial_delay_ms`，之后每 `interval_ms` 再发一次按下，中间不松开。返回之后可以发 `screenshot`。

与 `key_sequence_bg_*` **互斥**：同一时间只有一种后台键盘任务。再次 start（hold 或 sequence）时，先停掉旧任务并松开残留键，再开新的。参数不合法时不会动当前任务。

`key_hold_bg_stop` 只停长按：取消任务并立刻 `key_up`，不用等当前这次睡眠。当前没有长按时也返回成功。

`disconnect`、管道 stdin 结束、WebSocket 断开会松开所有后台残留键。进程被直接杀掉时不会补，被控端约 360 秒后自行松开。没有播完事件。

```json
{"cmd": "key_hold_bg_start", "key": "a", "initial_delay_ms": 500, "interval_ms": 33}
{"cmd": "key_hold_bg_stop"}
```

```json
{"id": 0, "ok": true}
{"id": 0, "ok": false, "error": "key hold requires a Windows peer, peer platform is Linux"}
```

不传 `id` 时响应里的 `id` 为 0。

### key_sequence_bg_start / key_sequence_bg_stop — 后台按键序列

`keys_seq` 语义与阻塞版 `key_sequence` 相同，支持叠键。只接受 **Windows 被控端**。启动立刻返回，后台按数组顺序播。返回后可以发 `screenshot`。

与 `key_hold_bg_*` 互斥（见上）。`key_sequence_bg_stop` 打断播放，并对仍处于 down 的键补 `key_up`。当前没有在播序列时也返回成功。没有播完事件；需要的话由调用方按总时长等待。

```json
{
  "cmd": "key_sequence_bg_start",
  "keys_seq": [
    {"action": "key_down", "key": "A", "delay_ms": 100},
    {"action": "key_down", "key": "S", "delay_ms": 100},
    {"action": "key_up", "key": "A", "delay_ms": 100},
    {"action": "key_down", "key": "D", "delay_ms": 100},
    {"action": "key_up", "key": "S", "delay_ms": 100},
    {"action": "key_up", "key": "D", "delay_ms": 30}
  ]
}
{"cmd": "key_sequence_bg_stop"}
```

```json
{"id": 0, "ok": true}
{"id": 0, "ok": false, "error": "key sequence bg requires a Windows peer, peer platform is Linux"}
```

### 画质/帧率/分辨率

```json
{"cmd": "set_quality", "quality": "best"}
{"cmd": "set_quality", "quality": "custom", "value": 80}
{"cmd": "set_fps", "fps": 5}
{"cmd": "set_resolution", "display": 0, "width": 1280, "height": 720}
```

### 事件推送

管道模式写在 **stderr**（stdout 专留给命令响应和截图二进制，避免插到帧中间）。WebSocket 仍走同一个 JSON 文本帧。

```json
{"event": "connected", "direct": false, "secured": true, "stream": "Relay"}
{"event": "disconnected", "reason": "closed"}
{"event": "error", "msg": "..."}
```

### 截图二进制帧

每帧固定 20 字节头：

```
字节 0-3:   magic  (u32 LE, 固定 "RSDK" = 0x4B445352)
字节 4-7:   width  (u32 LE)
字节 8-11:  height (u32 LE)
字节 12-15: fmt    (0=ABGR, 1=ARGB, 2=RGB)
字节 16-19: stride (bytes per row)
字节 20+:   pixels (stride × height bytes)
```
