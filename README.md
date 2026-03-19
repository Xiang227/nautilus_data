# Nautilus Data

## 📖 项目简介

`Nautilus Data` 是一个专业的数据管理和处理工具，用于从 DW 数仓获取 A 股市场历史数据并转换为 Nautilus Trader 格式。该项目为量化交易和回测提供高质量的数据支持，支持多进程并行下载、智能增量更新、数据复权处理等高级功能。

## ✨ 核心特性

### 🚀 高性能数据处理

- **多进程并行下载**：充分利用多核 CPU 资源，大幅提升数据下载效率
- **智能增量更新**：自动判断数据是否需要更新，仅下载缺失数据，节省时间和带宽
- **数据复权处理**：支持前复权、后复权等多种复权方式，确保回测准确性
- **格式转换优化**：自动将原始 CSV 数据转换为高效的 Parquet 格式
- **K线聚合功能**：支持将 1 分钟数据聚合为 5/15/30/60 分钟等多种周期

### 📊 数据类型支持

| 数据类型 | 频率 | 说明 |
|---------|------|------|
| 分钟 Bar 数据 | 1分钟 | 提供开盘价、最高价、最低价、收盘价、成交量、成交额，支持 Parquet 格式 |
| 日线数据 | 日线 | 提供完整的日线 OHLCV 数据，仅提供 CSV 原始格式 |
| 聚合数据 | 5/15/30/60分钟 | 支持多周期 K 线数据聚合，Parquet 格式 |
| 复权因子数据 | - | 支持前复权、后复权因子计算 |
| 交易日期 | - | 交易日历数据，用于数据对齐 |

### 🏢 标的分类支持

支持 A 股市场全品类标的：

| 市场 | 股票 | 债券 | 基金 | 指数 |
|-----|------|------|------|------|
| **上海证券交易所 (SH)** | 600000-900999 | 9000-199999 | 500000-599999 | 1-999 |
| **深圳证券交易所 (SZ)** | 000001-309999 | 100000-140999 | 150000-184999 | 395000-999999 |

## 📁 项目结构

```
nautilus_data/
├── adapters/
│   └── tantra/                    # Tantra 适配器模块
│       ├── __init__.py
│       ├── core.py                # 核心配置和初始化
│       ├── config.py              # 配置文件管理
│       ├── data.py                # 数据处理工具
│       ├── execution.py           # 执行引擎
│       ├── providers.py           # 数据提供者接口
│       ├── providers1.py          # 备用数据提供者
│       ├── aggregator/            # 数据聚合模块
│       ├── common/                # 公共工具模块
│       ├── dw/                    # 数仓（DW）接口
│       ├── model/                 # 数据模型定义
│       ├── stats/                 # 统计分析模块
│       └── wrangler/              # 数据整理器（格式转换）
├── catalog/
│   ├── day01/data/                # 日线数据目录（CSV 原始格式为主）
│   ├── min01/data/                # Parquet 格式的 1 分钟数据目录
│   ├── min05/data/                # Parquet 格式的 5 分钟数据目录
│   ├── min15/data/                # Parquet 格式的 15 分钟数据目录
│   └── min60/data/                # Parquet 格式的 60 分钟数据目录
├── download/                      # 原始数据下载目录
│   ├── adj_day01/                 # 复权日线数据
│   ├── adj_min01/                 # 复权分钟数据
│   ├── base/                      # 基础数据（交易日历等）
│   ├── raw_day01/                 # 原始日线数据
│   ├── raw_min01/                 # 原始分钟数据
│   └── sp/                        # 历史股池数据目录
├── aggregators.py                  # K线聚合脚本
├── auto_run_and_push.bat          # Windows 自动执行脚本
├── loaddata_wrangler.py           # 主数据加载和整理脚本
├── test.py                        # 测试脚本
├── requirements.txt               # Python 依赖包列表
├── CHANGELOG.md                   # 版本更新历史
└── README.md                      # 项目说明文档
```

## 🛠️ 安装指南

### 环境要求

- **Python**: 3.8 或更高版本
- **操作系统**: Windows / Linux / macOS
- **内存**: 建议 4GB 以上
- **磁盘空间**: 根据数据量，建议预留 50GB 以上空间

### 快速安装

1. **克隆项目仓库**
```bash
git clone <repository-url>
cd nautilus_data
```

2. **创建虚拟环境**（强烈推荐）
```powershell
# Windows PowerShell
python -m venv .venv
.venv\Scripts\activate
```

```bash
# Linux / macOS
python -m venv .venv
source .venv/bin/activate
```

3. **安装依赖包**
```bash
pip install -r requirements.txt
```

### 配置环境

项目主要配置位于 `adapters/tantra/config.py`：

| 配置项 | 说明 | 默认值 |
|-------|------|--------|
| **Redis配置** | | |
| `redis_host` | Redis 服务器地址 | localhost |
| `redis_port` | Redis 端口 | 6379 |
| `redis_db` | 数据库编号 | 0 |
| **MySQL配置** | | |
| `host` | 数据库服务器地址 | localhost |
| `port` | 数据库端口 | 3306 |
| `user` | 数据库用户名 | - |
| `password` | 数据库密码 | - |
| `db` | 数据库名称 | - |

## 📖 使用方法

### 方式一：自动执行（推荐）

Windows 系统可直接运行批处理脚本：

```powershell
auto_run_and_push.bat
```

该脚本会自动完成以下步骤：
1. 激活虚拟环境
2. 下载数据
3. 整理数据为 Parquet 格式

> **注意**: Git 提交和推送功能默认已注释，如需自动提交到 Git，请取消脚本中相关注释。

### 方式二：手动执行

运行主脚本进行数据下载和处理：

```bash
python loaddata_wrangler.py
```

### 方式三：K线聚合

将 1 分钟数据聚合为其他周期：

```bash
# 聚合为 5 分钟数据
python aggregators.py

# 或在 Python 中调用
from aggregators import aggregate_min01_to_period

# 聚合为 5 分钟
stats = aggregate_min01_to_period(
    source_path="catalog/min01",
    target_path="catalog/min05",
    period=5,
    workers=8  # 使用 8 个进程
)

# 聚合为 15 分钟
stats = aggregate_min01_to_period(
    source_path="catalog/min01",
    target_path="catalog/min15",
    period=15,
    workers=8
)
```

### 自定义配置

#### 1. 选择标的类型

```python
# 指定要下载的标的类型
type_list = ["SH_STK", "SZ_STK"]      # 沪深股票
type_list = ["SH_IDX", "SZ_IDX"]      # 沪深指数
type_list = ["SH_FUND", "SZ_FUND"]    # 沪深基金
type_list = ["SH_BOND", "SZ_BOND"]    # 沪深债券
# 或组合使用
type_list = ["SH_STK", "SZ_STK", "SH_IDX", "SZ_IDX"]
```

#### 2. 设置时间范围

```python
# 设置数据下载的起始和结束日期
start_date = "2022-01-01"            # 起始日期
end_date = "2026-01-22"              # 结束日期（默认为当前日期）
```

#### 3. 自定义存储路径

```python
# 指定数据存储路径
download_path = Path.cwd() / "download/raw_min01"
```

## 📊 数据格式

### CSV 格式（原始数据）

存储在 `download/` 目录下，字段说明：

| 字段名 | 类型 | 说明 |
|-------|------|------|
| `tr_code` | string | 标的代码，格式：`代码.市场`（如 `600000.SH`） |
| `time` | datetime | 时间戳，格式：`YYYY-MM-DD HH:MM:SS` |
| `open` | decimal | 开盘价 |
| `high` | decimal | 最高价 |
| `low` | decimal | 最低价 |
| `close` | decimal | 收盘价 |
| `volume` | bigint | 成交量（股） |
| `amount` | decimal | 成交额（元） |

### Parquet 格式（处理后数据）

存储在 `catalog/min*/data/` 目录下，符合 Nautilus Trader 数据格式规范，具有以下优势：
- 更小的文件体积
- 更快的读写速度
- 更好的数据压缩
- 支持 Nautilus Trader 直接读取

## 🔧 主要功能模块

### 1. 数据下载模块

- **函数**: `load_bar_data_min01()`
- **功能**: 下载 1 分钟 Bar 数据
- **特性**:
  - 多进程并行下载
  - 智能增量更新
  - 按月分段下载
  - 自动去重和排序

### 2. 数据整理模块

- **函数**: `process_bar_data_min01()`
- **功能**: 将 CSV 数据转换为 Parquet 格式
- **特性**:
  - 数据类型推断
  - 标的代码标准化
  - 价格精度处理
  - Nautilus Trader 格式兼容

### 3. K线聚合模块

- **文件**: `aggregators.py`
- **功能**: 将 1 分钟数据聚合为多周期数据
- **支持周期**: 5/15/30/60 分钟
- **特性**:
  - 多进程并行处理
  - tqdm 进度条显示
  - 容错处理，失败标的自动记录
  - 成功后返回 bar 数量统计

```python
from aggregators import BarAggregator, aggregate_min01_to_period

# 使用聚合器类
aggregator = BarAggregator(
    source_catalog_path="catalog/min01",
    target_catalog_path="catalog/min05"
)

# 聚合所有标的为 5 分钟数据
stats = aggregator.aggregate(
    target_interval=5,
    workers=8
)

# 使用便捷函数聚合为 15 分钟
stats = aggregate_min01_to_period(
    source_path="catalog/min01",
    target_path="catalog/min15",
    period=15,
    workers=8
)
```

### 4. 数据复权模块

- **功能**: 对历史数据进行复权处理
- **支持**:
  - 前复权
  - 后复权
  - 不复权
- **用途**: 消除分红、拆股等对价格的影响

### 5. 交易日历模块

- **函数**: `load_trading_dates()`
- **功能**: 加载交易日历数据
- **用途**: 数据对齐、时间过滤

## 📦 核心依赖

| 依赖包 | 版本 | 用途 |
|-------|------|------|
| `nautilus_trader` | 1.222.0 | 量化交易框架 |
| `pandas` | 2.3.3 | 数据处理 |
| `numpy` | 2.4.1 | 数值计算 |
| `pyarrow` | 23.0.0 | Parquet 格式支持 |
| `redis` | 7.1.0 | Redis 客户端 |
| `pyodbc` | 5.3.0 | 数据库连接 |
| `tqdm` | 4.67.1 | 进度条显示 |
| `boto3` | 1.42.31 | AWS S3 接口 |
| `aiohttp` | 3.13.3 | 异步 HTTP 客户端 |
| `s3fs` | 2026.1.0 | S3 文件系统接口 |

完整依赖列表请查看 [requirements.txt](requirements.txt)

## 📝 版本历史

详细更新记录请查看 [CHANGELOG.md](CHANGELOG.md)

### 主要版本

| 版本 | 日期 | 更新内容 |
|-----|------|---------|
| **v1.0.0** | 2025-09-24 | 初始版本，实现 DW 数仓数据获取及转换 |
| **v1.1.0** | 2025-11-25 | 实现下载数据与整理数据功能分离 |
| **v1.2.0** | 2025-12-26 | 增加数据复权处理功能 |
| **v1.3.0** | 2026-01-12 | 修订部分数据 bug |
| **v1.4.0** | 2026-01-20 | 修订数据下载部分 bug，不再提供日线 Parquet 数据，升级到 nautilus_trader 1.222.0 |
| **v1.5.0** | 2026-01-22 | 再次修订数据检查部分，增加自动更新 bat 脚本 |
| **v1.6.0** | 2026-02-10 | 新增 K 线聚合模块 aggregators.py，支持多周期数据聚合 |

## ⚠️ 注意事项

1. **数据更新频率**: 建议每日收盘后执行一次数据更新
2. **存储空间**: 根据数据量预留足够的磁盘空间（建议 50GB+）
3. **网络连接**: 需要稳定的网络连接访问 DW 数仓
4. **并发限制**: 多进程下载/聚合时注意服务器负载，默认使用 CPU 核心数
5. **数据质量**: 下载完成后建议抽样检查数据完整性
6. **版本兼容**: 使用前请确认 Nautilus Trader 版本兼容性（当前要求 1.222.0）
7. **虚拟环境**: 强烈建议使用虚拟环境（venv）隔离项目依赖

## 🚀 性能优化建议

1. **并发控制**: 根据服务器性能调整多进程数量，避免过度占用资源
2. **增量更新**: 充分利用智能增量更新功能，避免重复下载
3. **存储优化**: Parquet 格式相比 CSV 节省约 70% 存储空间
4. **缓存策略**: Redis 缓存可显著提升交易日历等基础数据的访问速度
5. **聚合优化**: 聚合大行情数据时可适当增加 workers 数量

## 🤝 贡献指南

欢迎提交 Issue 和 Pull Request！

### 开发环境设置

```bash
# 克隆仓库
git clone <repository-url>
cd nautilus_data

# 创建开发环境
python -m venv .venv
.venv\Scripts\activate

# 安装开发依赖
pip install -r requirements.txt
pip install black pytest flake8
```

### 代码规范

- 遵循 PEP 8 代码规范
- 使用 Black 进行代码格式化
- 添加必要的注释和文档字符串
- 编写单元测试

## 📄 许可证

本项目由 TANTRA 版权所有，保留所有权利。

## 📞 联系方式

如有问题或建议，请通过以下方式联系：
- 提交 GitHub Issue
- 发送邮件至项目维护者

---

**最后更新**: 2026-02-10
