# Mouskip | 跳鼠

**中文（默认）** | [English](README.en.md)

> [!WARNING]
> **Mouskip 是一个由 AI 协助维护、主要供个人使用的 [feschber/lan-mouse](https://github.com/feschber/lan-mouse) fork。**
>
> 它存在的原因是上游合并 PR 较慢：这个 fork 会挑选并合并已经过社区审阅、
> 但尚未合入上游的修复。合并审阅和冲突处理有 AI 参与，因此必然比上游
> 正式维护的版本更粗糙，边角问题也更多。严肃生产环境请优先使用
> [上游 Lan Mouse](https://github.com/feschber/lan-mouse)。
>
> Mouskip 与 Lan Mouse 保持网络协议兼容。产品名、图标、应用 ID 和安装包
> 品牌已经改为 Mouskip；`lan-mouse` 可执行文件、配置目录、环境变量、IPC
> socket、部分服务名和部分发布产物名称仍暂时保留，作为兼容标识。
>
> English: this is a rough AI-maintained personal-use fork of upstream Lan Mouse.
> Use upstream for anything serious.

[![CI](https://github.com/lucgray/mouskip/actions/workflows/rust.yml/badge.svg)](https://github.com/lucgray/mouskip/actions/workflows/rust.yml) [![Release](https://github.com/lucgray/mouskip/actions/workflows/release.yml/badge.svg)](https://github.com/lucgray/mouskip/actions/workflows/release.yml) [![license](https://img.shields.io/badge/license-GPL--3.0--or--later-blue.svg)](https://github.com/lucgray/mouskip/blob/main/Cargo.toml)

一套键鼠，操作多台电脑。

鼠标一跳，键盘跟上。Mouse jumps. Keyboard follows.

Mouskip（跳鼠）是跨平台鼠标和键盘共享工具，类似 Apple 设备上的
通用控制。同一套鼠标和键盘可以在局域网中的多台电脑之间移动，相当于
软件 KVM。它使用 Rust 编写，默认提供 GTK 4 / libadwaita 图形界面。

<p>
    <img alt="Mouskip 中文界面" src="/screenshots/mouskip-zh.png?raw=true" width="49%">
    <img alt="Mouskip English UI" src="/screenshots/mouskip.png?raw=true" width="49%">
</p>

## 加密

Mouskip 使用 [WebRTC.rs](https://github.com/webrtc-rs/webrtc) 提供的 DTLS
实现加密所有网络流量。目前没有对计时侧信道攻击的额外缓解措施。

## 系统支持

当前主流桌面环境和操作系统大多已支持，包括：

- GNOME 45 及以上
- KDE Plasma 6.1 及以上
- 大多数基于 wlroots 的合成器，包括 Sway 1.8+、Hyprland 和 Wayfire
- 原生 X11 桌面
- Windows
- macOS

### 注意事项和已知问题

> [!Important]
> - **X11**：原生会话可以发送和接收。未指定后端时，Mouskip 在明确标记为
>   X11 的桌面上优先使用 `x11`。发送端必须能同时独占指针和键盘，接收端
>   需要 XTEST。若登录管理器没有标记会话类型，可在 `config.toml` 顶层指定
>   `capture_backend = "x11"` 和 `emulation_backend = "x11"`。这不代表
>   XWayland 可以捕获整个 Wayland 桌面。
>
> - **Sway / wlroots**：即使没有 libei，`wlroots` 接收端也会根据本机键盘映射
>   处理 Ctrl、Shift、Alt 和 Super。左右键同时按下时，松开一侧不会取消另一侧。
>   Windows 和 X11 发送端还会同步用鼠标跨屏时已经按住的修饰键。不同布局下
>   右 Alt 可能是 AltGr，以接收端键盘映射为准。
>
> - **Wayfire**：缺少快捷键抑制协议时，`layer-shell` 仍会请求键盘焦点和指针
>   锁定，但桌面保留的快捷键可能留在本机。此时“首选项 → 输入”和日志会提示。
>   如需转发这些组合键，请把 `shortcuts-inhibit` 追加到 `wayfire.ini` 的
>   `[core]` → `plugins` 列表，保留原有插件，然后重启 Wayfire。是否允许
>   转发仍由合成器决定。
>
> - **Windows**：默认只使用系统光标。接收端没接鼠标、看不到指针时，在
>   **首选项 → 输入 → 软件光标** 手动开启，或在 `config.toml` 顶层设置
>   `software_cursor = true`。远程控制期间，系统光标隐藏时才补画箭头；
>   系统光标恢复、控制结束或关闭开关后箭头消失。应用主动隐藏指针时也可能
>   出现箭头；全屏独占或安全桌面不保证可见。不会更改 Windows 鼠标键设置。

更完整的平台和后端矩阵见[详细系统支持](#详细系统支持)。

### evdev 输入模拟后端（Linux）

在 Linux 上，Mouskip 可以通过虚拟 `evdev`/`uinput` 设备模拟输入。这个
后端不依赖具体合成器，适合作为远程桌面 portal 不可用时的回退方案
（例如 COSMIC）。

它需要访问 `/dev/uinput`。不建议直接以 root 运行，可以通过专用用户组和
udev 规则授权：

```sh
sudo groupadd --system lan-mouse
sudo usermod -aG lan-mouse <username>
echo 'KERNEL=="uinput", GROUP="lan-mouse"' | sudo tee /lib/udev/rules.d/05-lan-mouse.rules
```

注销重新登录（或重启）后用户组才会生效。除已识别的原生 X11 会话外，`/dev/uinput` 可访问时会自动
优先使用 `evdev`；不可访问时会回退到其他输入模拟后端。也可以用
`--emulation-backend evdev` 或配置文件里的 `emulation_backend = "evdev"`
显式选择。

### Android 和 iOS

[rohitsangwan01](https://github.com/rohitsangwan01) 提供了 Android / iOS
应用的概念验证：[lan-mouse-mobile](https://github.com/rohitsangwan01/lan-mouse-mobile)。
它可以作为 Mouskip 支持的设备的远程控制端。

## 安装

Mouskip 目前只从这个 fork 的 [GitHub Releases](https://github.com/lucgray/mouskip/releases)
分发。各发行版仓库、`winget`、nixpkgs、Terra、AUR 等上游分发渠道里的
`lan-mouse` 包安装的是上游 Lan Mouse，不是 Mouskip。

### Windows

下载 Windows MSI/bootstrapper 安装器或便携 zip。安装器包含所需 GTK
运行时，并注册 Windows 服务和防火墙规则。安装后的服务显示名是 Mouskip；
服务 ID 和可执行文件名仍为 `lan-mouse`，用于过渡期兼容。

### macOS

1. 从 Releases 页面下载对应 Mac 架构（Intel 或 ARM）的包。
2. 解压。
3. 执行 `xattr -rd com.apple.quarantine "Mouskip.app"` 移除隔离标记。
4. 启动 `Mouskip.app`，并授予“输入监控”和“辅助功能”权限。
5. 使用菜单栏图标打开设置窗口或退出 Mouskip。打包后的 macOS 版本
   默认作为菜单栏应用运行，不保留 Dock 图标。

### Linux

Releases 中提供预编译二进制。GTK 4 和 libadwaita 运行时依赖需要另行安装。

手动安装：

```sh
# 安装 lan-mouse（把 path/to/ 换成实际路径）
sudo cp path/to/lan-mouse /usr/local/bin/

# 安装应用图标
sudo mkdir -p /usr/local/share/icons/hicolor/256x256/apps
sudo cp lan-mouse-gtk/resources/icons/256x256/apps/io.github.lucgray.Mouskip.png /usr/local/share/icons/hicolor/256x256/apps/

# 更新图标缓存
gtk-update-icon-cache /usr/local/share/icons/hicolor/

# 安装 desktop entry
sudo mkdir -p /usr/local/share/applications
sudo cp io.github.lucgray.Mouskip.desktop /usr/local/share/applications

# 使用 firewalld 时：安装防火墙服务定义
sudo cp firewall/lan-mouse.xml /etc/firewalld/services
# 然后在 firewalld 设置里启用该服务
```

### 手动编译和安装

```sh
cargo build --release
sudo cp target/release/lan-mouse /usr/local/bin/
```

编译时会根据当前 Rust 工具链自动裁剪不支持的平台。也可以通过
[cargo features](https://doc.rust-lang.org/cargo/reference/features.html)
手动启用或禁用后端和前端；可用 feature 见 [Cargo.toml](./Cargo.toml)。

## 开发

### Git pre-commit hook

仓库提供本地 hooks 目录 `.githooks/`，其中的 `pre-commit` 会在提交前运行
格式化、clippy 和测试。它是可选的，但能避免提交格式错误、lint 失败或
测试失败的代码。

1. 确认 hook 可执行：

```sh
chmod +x .githooks/pre-commit
```

2. 每个 clone 执行一次，让 git 使用该 hooks 目录：

```sh
git config core.hooksPath .githooks
```

`pre-commit` 会运行 `cargo fmt --all`（若文件被格式化修改则失败）、
`cargo clippy --workspace --all-targets --all-features -- -D warnings` 和
`cargo test --workspace --all-features`。

### 依赖和源码编译

<details>
    <summary>macOS</summary>

```sh
# 安装依赖
brew install libadwaita pkg-config imagemagick
cargo install cargo-bundle
# 生成 macOS 图标文件
scripts/makeicns.sh
# 创建 .app bundle
cargo bundle
# 拷贝动态库进 bundle，并修正 bundle 内引用
scripts/copy-macos-dylib.sh
```
</details>

<details>
    <summary>Ubuntu 及衍生发行版</summary>

```sh
sudo apt install pkg-config imagemagick libadwaita-1-dev libgtk-4-dev libx11-dev libxtst-dev
```
</details>

<details>
    <summary>Arch 及衍生发行版</summary>

```sh
sudo pacman -S libadwaita gtk libx11 libxtst imagemagick
```
</details>

<details>
    <summary>Fedora 及衍生发行版</summary>

```sh
sudo dnf install libadwaita-devel libXtst-devel libX11-devel ImageMagick
```
</details>

<details>
    <summary>Nix</summary>

```sh
nix-shell .
```
</details>

<details>
    <summary>Nix flake</summary>

```sh
nix develop
```
</details>

<details>
    <summary>Windows</summary>

- 先安装 [Rust](https://www.rust-lang.org/tools/install)。
- 然后按 [gtk-rs.org](https://gtk-rs.org/gtk4-rs/stable/latest/book/installation_windows.html)
  的说明安装 GTK。

简要流程：

在**管理员 PowerShell** 中：

```powershell
# 安装 Chocolatey
Set-ExecutionPolicy Bypass -Scope Process -Force; iex ((New-Object System.Net.WebClient).DownloadString('https://community.chocolatey.org/install.ps1'))

# 安装 gvsbuild 依赖
choco install python git msys2 visualstudio2022-workload-vctools
```

在**普通 PowerShell** 中：

```powershell
python -m pip install --user pipx
python -m pipx ensurepath
```

重新打开 PowerShell 后：

```powershell
pipx install gvsbuild

# 编译 GTK 和 libadwaita
gvsbuild build gtk4 libadwaita librsvg adwaita-icon-theme
```

**必须把** `C:\gtk-build\gtk\x64\release\bin` **加入 `PATH`**，否则项目无法编译。
如果不想编译 GTK，也可以禁用 GTK 前端（见上方 Cargo features 说明）。
</details>

## 使用

<details open>
    <summary>GTK 图形界面</summary>

默认直接运行 `lan-mouse` 会打开 GTK 图形界面。

要连接一台需要控制的设备，点击 `添加` 按钮并输入设备主机名。随后在
*远端* 设备的“传入连接”区域点击 `授权`，允许你的*本机*连接。本机指纹
显示在“常规”区域，格式类似 `aa:bb:cc:...`。

已授权设备可以写入配置文件持久保存（见[配置](#配置)）。

如果仍然无法进入设备，请确认防火墙放行了 UDP `4242`（或你配置的端口）。

#### Linux 和 macOS 托盘

在 macOS 以及支持系统托盘的 Linux 桌面上，Mouskip 可以作为托盘应用运行：
关闭窗口只会隐藏窗口，程序继续在托盘中运行；托盘菜单可以重新打开窗口
或完全退出。重复启动 `lan-mouse` 会重新显示已有实例的窗口。设置环境变量
`LAN_MOUSE_HIDDEN=1` 可以静默启动到托盘，不打开窗口。

Linux 托盘使用 StatusNotifierItem 规范，KDE Plasma、XFCE、waybar 等多数
桌面或面板原生支持。GNOME 需要安装
[AppIndicator 扩展](https://extensions.gnome.org/extension/615/appindicator-support/)。
如果没有可用托盘，Mouskip 会回退到旧行为：关闭窗口即退出。

当 GUI 连接到已经运行的 daemon（例如 [systemd 服务](#systemd-服务)）时，
它只是普通客户端窗口：不会创建托盘图标，关闭窗口只退出 GUI，daemon
会继续运行。

#### Windows 托盘

在 Windows 上，Mouskip 运行在通知区域：关闭窗口只会隐藏窗口，程序继续
在托盘中运行；托盘菜单可以重新打开窗口或退出。再次启动 `lan-mouse`
会打开独立窗口。设置 `LAN_MOUSE_HIDDEN=1` 可以静默启动到托盘。
</details>

<details>
    <summary>命令行界面</summary>

传入 `cli` 子命令即可使用命令行界面：

```sh
lan-mouse cli help
```

查看某个命令的详细用法：

```sh
lan-mouse cli <cmd> help
```
</details>

<details>
    <summary>Daemon 模式</summary>

使用 `daemon` 子命令可以让 Mouskip 在后台运行（例如配合 systemd 服务）：

```sh
lan-mouse daemon
```
</details>

## systemd 服务

如果希望随图形会话自动启动，可以使用仓库里的
[systemd service](service/lan-mouse.service)：

```sh
cp service/lan-mouse.service ~/.config/systemd/user
systemctl --user daemon-reload
systemctl --user enable --now lan-mouse.service
```

> [!Important]
> 请确认 `ExecStart=/usr/bin/lan-mouse daemon` 指向实际的 `lan-mouse`
> 二进制；如果是手动安装，路径可能不是 `/usr/bin`。

## launchd Agent（macOS）

在 macOS 上，lan-mouse 必须运行在图形化的**用户**会话中，因为它用于
捕获和模拟输入的 CGEvent tap 在系统上下文中不存在。Launch**Daemon**
（`/Library/LaunchDaemons`）无法工作，必须使用 Launch**Agent**
（`~/Library/LaunchAgents`）：

```sh
cp service/io.github.lucgray.Mouskip.plist ~/Library/LaunchAgents
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.github.lucgray.Mouskip.plist
```

> [!Important]
> 请让 `ProgramArguments` 指向实际的 `lan-mouse` 二进制。launchd 任务
> 本身也必须在“系统设置 → 隐私与安全性”中获得“辅助功能”和“输入监控”
> 权限，因为 TCC 跟踪的是负责进程。

## 配置

启动时会读取 `$XDG_CONFIG_HOME/lan-mouse/config.toml` 来自动加载客户端。
`$XDG_CONFIG_HOME` 默认是 `~/.config/`。

可以从下面的示例开始：

### 示例配置

> [!TIP]
> release bind 中的按键名来自
> [input-event/src/scancode.rs](input-event/src/scancode.rs#L176)。
> 这些命名未来可能调整。

> [!TIP]
> 默认按 ScrollLock 可以切换“mouse jail”。启用后，鼠标被限制在本机，
> 无法越过屏幕边缘进入对端；再按一次解除。

```toml
# 示例配置

# 返回本机控制权的组合键
release_bind = [ "KeyA", "KeyS", "KeyD", "KeyF" ]

# mouse jail 切换键
jail_bind = [ "KeyScrollLock" ]

# 可选端口（默认 4242）
port = 4242

# 可选 GTK 界面语言，例如 "zh_CN" 或 "en"。
# 不设置则跟随系统语言；下次启动前端时生效。
language = "zh_CN"

# 接收端可选的按键重复时序，单位毫秒。只有 macOS 和 Windows
# 输入模拟后端使用（其他平台交给 OS 生成 repeat）：
# key_repeat_delay 是按住多久后开始重复，key_repeat_interval 是重复间隔。
# 默认值分别是 500 和 32。
key_repeat_delay = 500
key_repeat_interval = 32

# 可选 enter binds：不用把指针移动到屏幕边缘，也可以按组合键
# 进入对应位置的客户端（见下文“用组合键进入客户端”）
[enter_binds]
right = [ "KeyLeftCtrl", "KeyLeftAlt", "KeyRight" ]

# 对从其他设备收到的输入做后处理
[input_post_processing]
# 缩放相对指针移动，默认 1.0
mouse_sensitivity = 1.0
# 反转连续和离散滚动，默认 false
invert_scroll = false

# 允许连入的 TLS 证书指纹
[authorized_fingerprints]
"bc:05:ab:7a:a4:de:88:8c:2f:92:ac:bc:b8:49:b8:24:0d:44:b3:e6:a4:ef:d7:0b:6c:69:6d:77:53:0b:14:80" = "iridium"

# 定义右侧客户端，主机名 iridium
[[clients]]
# 位置：left | right | top | bottom
position = "right"
hostname = "iridium"
# Mouskip 启动后立即激活该客户端
activate_on_startup = true
# 可选已知 IP 地址
ips = ["192.168.178.156"]

# 定义左侧客户端，IP 192.168.178.189
[[clients]]
position = "left"
# hostname 可选；不写 hostname 时至少需要一个 IP
hostname = "thorium"
ips = ["192.168.178.189", "192.168.178.172"]
# 可选端口
port = 4242
```

位置可写 `left`、`right`、`top` 或 `bottom`。输入后处理配置在接收端生效，
只作用于该设备模拟出来的事件。这两项也可以运行时修改：

```sh
lan-mouse cli set-mouse-sensitivity 1.5
lan-mouse cli invert-scrolling true
```

### 用组合键进入客户端

`[enter_binds]` 条目可以让某个位置通过组合键触达，不必把指针移动到
对应屏幕边缘：

```toml
[enter_binds]
right = [ "KeyLeftCtrl", "KeyLeftAlt", "KeyRight" ]
top = [ "KeyLeftCtrl", "KeyLeftAlt", "KeyUp" ]
```

bind 按位置而不是按客户端配置，因为进入动作本身基于位置：
越过某个边缘会进入该边缘上的*所有*客户端，bind 也一样。

bind 在*发送输入*的机器上生效，行为与越过对应边缘完全一致：开始捕获、
指针跳转到该边缘，之后仍用 `release_bind` 返回本机。因此它只会在捕获
未激活时触发，并且要求该位置当前有 active client。

组合键本身会在本机消费，不会转发，所以远端开始时没有按键处于按下状态。
这与 `release_bind` 的行为一致。如果切换后继续按住 bind 的修饰键，远端
不会知道它们仍处于按下状态；需要松开后再按一次。

> [!NOTE]
> 目前 macOS 和 Windows 捕获后端支持。Linux 后端在捕获未激活时看不到
> 输入，因此这些 bind 会被忽略（见上游
> [#260](https://github.com/feschber/lan-mouse/issues/260)）。

跨越边缘时，光标在边缘上的相对位置也会传递给对端。例如从右边缘靠近顶部
的位置离开，会出现在对端左边缘靠近顶部的位置；如果两边屏幕尺寸不同会
按比例缩放。返回控制权时也一样，即使对端没有对应的 `[[clients]]` 配置：
离开的一侧会报告它看到的到达位置，所以光标会出现在那里，而不是回到
最初进入点。

当前支持情况：

| 平台 | 发送时报告本机跨越位置 | 接收时应用对端位置 |
|---|---|---|
| macOS | 支持 | 支持 |
| Windows | 支持 | 支持，按虚拟桌面计算 |
| 原生 X11 | 支持 | 支持，按 X screen 计算 |
| Wayland | 取决于捕获后端 | 不支持绝对定位时由合成器决定 |

回退只是保持旧行为，不会破坏连接，只是那一段跨越不保留位置。

### 为其他操作系统重映射按键

`[input_pre_processing]` 会在输入发往其他设备前重写事件。`remap_keys`
逐键替换，适合协调不同系统的修饰键布局。例如把 Mac 的 Command 作为
Control 发送、把 Control 作为 Super 发送，让 Cmd+C 在 Windows 或 Linux
对端仍然复制：

```toml
[input_pre_processing.remap_keys]
KeyLeftMeta = "KeyLeftCtrl"
KeyLeftCtrl = "KeyLeftMeta"
```

重映射发生在*发送端*，本机不受影响：`release_bind` 和本机快捷键仍然
看到物理按键。

`remap_keys` 是无条件的逐键替换，无法区分“单独按 Command”和
“Command 是组合键的一部分”。`remap_chords` 用于后一种情况：只有按住
修饰键并按某个 trigger 键时，才把修饰键作为另一种键发送；其他时候不变。
典型场景是让 Cmd+Tab 到达 Windows 对端时成为 Alt+Tab（应用切换器），
而 Cmd+C 仍然是 Ctrl+C：

```toml
[[input_pre_processing.remap_chords]]
modifier = "KeyLeftMeta"
trigger = "KeyTab"
to = "KeyLeftAlt"
```

按住 modifier 后按下的如果不是 `trigger`——普通按键、点击或滚动——
仍然回退到 `remap_keys`。先按另一个修饰键（例如 Shift，用
Cmd+Shift+Tab 反向切换）不会取消 chord；纯指针移动则完全忽略，因此
按住修饰键时不小心抖动鼠标也不会破坏 chord。

### 为其他操作系统反转滚动方向

`invert_scroll_vertical` 和 `invert_scroll_horizontal` 会在滚动事件发往
其他设备前反转方向。主要用于 macOS 的“自然滚动”到达使用传统滚动方向的
Windows 或 Linux 对端时，避免远端滚轮方向感觉相反：

```toml
[input_pre_processing]
invert_scroll_vertical = true
invert_scroll_horizontal = false
```

和 `remap_keys` 一样，这只在*发送端*生效，本机滚动不受影响。

### GTK 偏好设置和国际化

GTK 前端的“首选项”窗口覆盖日常设置：界面语言、
通知、剪贴板共享、下载目录、滚动反转、鼠标灵敏度、Windows 软件光标、按键重复时序
和监听端口。支持的后端会立即应用变更，并持久化到 `config.toml`。

“剪贴板已共享”等提示默认显示为窗口内横幅；“偏好设置 → 通知”
（或 `config.toml` 中的 `notification_mode`）可以把它们改为系统通知，
或两者同时显示。完全没有前端连接时（仅 daemon 运行或托盘窗口隐藏时），
daemon 在 Linux 和 macOS 上会回退到桌面通知，避免提示不可见：

```toml
notification_mode = "system"  # "app"（默认） | "system" | "both"
```

翻译使用 gettext：翻译文件位于 `lan-mouse-gtk/po/`，构建时编译成 `.mo`
并嵌入二进制，不需要额外安装语言文件。界面语言默认跟随系统语言，
也可以用 `config.toml` 顶层的 `language` 或“偏好设置 → 语言”覆盖；
重启前端后生效。目前内置 `zh_CN`；英文是源语言。

### 剪贴板共享

剪贴板共享默认启用。文本和图片会同步到已连接的对端，复制文件后则在
切入目标电脑时开始传输。可以在 GTK 偏好设置中关闭，或配置：

```toml
enable_clipboard = false
```

文本和 PNG 图片上限 256 MiB，超过单个数据报容量后会分片传输。
文件改走独立的 TLS 流，双方都须支持文件流协议。发送端需允许对端
访问与键鼠共享相同端口号的 TCP 端口。接收端保存文件后，只有本地
剪贴板没有新内容时才会写入文件列表。进度可在托盘查看，结果由系统通知提示。

传输的文件默认进入 `~/Downloads`（或系统下载目录）；目录和非普通文件
会跳过。可以在 GTK 偏好设置的“下载目录”中修改，也可以设置
`config.toml` 顶层 `download_dir`：

```toml
download_dir = "/path/to/folder"
```

目录不存在时会自动创建。

## 路线图

- [x] GTK + libadwaita 图形前端
- [x] 遵循 xdg-config-home 的配置文件位置
- [x] IP 地址切换
- [x] 活性检测：客户端不可达时自动释放鼠标
- [x] 活性检测：服务端离线时自动释放按键
- [x] macOS KeyCode 转换
- [x] libei 输入捕获
- [x] macOS 输入捕获
- [x] Windows 输入捕获
- [x] 加密
- [x] 剪贴板支持
- [x] 原生 X11 输入捕获
- [ ] 延迟测量和可视化
- [ ] 带宽占用测量和可视化

## 详细系统支持

要用一台设备*发送*输入，需要可用的 **input-capture** 后端；要*接收*输入，
则需要可用的 **input-emulation** 和 **input-capture** 后端。

程序会根据当前桌面环境或合成器自动选择合适的后端。下面列出 Mouskip
各输入模拟和捕获后端在不同平台上的支持情况。

### 输入模拟支持

| 桌面 / 后端 | wlroots | libei | remote-desktop portal | windows | macos | x11 |
|---|---|---|---|---|---|---|
| Wayland（wlroots） | 支持 |  |  |  |  |  |
| Wayland（KDE） |  | 支持 | 支持 |  |  |  |
| Wayland（GNOME） |  | 支持 | 支持 |  |  |  |
| Windows |  |  |  | 支持 |  |  |
| macOS |  |  |  |  | 支持 |  |
| X11 |  |  |  |  |  | 支持 |

- `wlroots`：使用 [wlr-virtual-pointer-unstable-v1](https://wayland.app/protocols/wlr-virtual-pointer-unstable-v1)
  和 [virtual-keyboard-unstable-v1](https://wayland.app/protocols/virtual-keyboard-unstable-v1)
  协议，多数 wlroots 合成器支持。
- `libei`：使用 [libei](https://gitlab.freedesktop.org/libinput/libei)，
  GNOME 45+ 和 KDE Plasma 6.1+ 支持。
- `xdp`：使用 [freedesktop remote-desktop-portal](https://flatpak.github.io/xdg-desktop-portal/#gdbus-org.freedesktop.portal.RemoteDesktop)，
  GNOME 和 Plasma 支持。
- `x11`：X11 会话后端。
- `windows`：Windows 后端。
- `macos`：macOS 后端。

### 输入捕获支持

| 桌面 / 后端 | layer-shell | libei | windows | macos | x11 |
|---|---|---|---|---|---|
| Wayland（wlroots） | 支持 |  |  |  |  |
| Wayland（KDE） | 支持 | 支持 |  |  |  |
| Wayland（GNOME） |  | 支持 |  |  |  |
| Windows |  |  | 支持 |  |  |
| macOS |  |  |  | 支持 |  |
| 原生 X11 |  |  |  |  | 支持 |

- `layer-shell`：在显示器边缘创建一像素宽窗口，通过
  [layer-shell 协议](https://wayland.app/protocols/wlr-layer-shell-unstable-v1)
  捕获光标。
- `libei`：使用 [libei](https://gitlab.freedesktop.org/libinput/libei)，
  GNOME 45+ 和 KDE Plasma 6.1+ 支持。
- `windows`：Windows 输入捕获后端。
- `macos`：macOS 输入捕获后端。
- `x11`：在 X screen 边缘触发，同步抓取键盘和指针后再开始发送。
