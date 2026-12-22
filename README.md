# Trip进程监控及跟进管理提示工具 v29

基于Streamlit、Oracle、pandas及streamlit-echarts的本地业务工具。包含Trip现场监控与包裹信息查询两个页面；数据库操作为只读查询，协调建议由人工执行。

## 功能
- 按订单应交日期与多个路线LIKE条件筛选Trip，获取入选Trip全部包裹。
- 交接与生命周期两类互斥预警，支持非运作时间扣除。
- 现场协调队列、包裹状态建议、员工/Trolley定位。
- 查询快照锁定、会话内跟进标记及标记历史。
- 已关车统计、交互柱形筛选、数据质量诊断。
- 包裹号、运单号、内部/外部订单号精确批量查询，任一字段OR匹配。
- 最近3次包裹查询输入回填或重新查询、全部查询结果CSV导出。
- 独立数据库工作进程、总超时终止、查询阶段诊断。

## 安全说明
原输入脚本内嵌真实连接地址、账号、密码，本交付版已移除。不要再提交原脚本或真实配置。
默认仅本机监听，没有独立应用认证；不要直接公开部署。业务SQL、默认路线、状态及操作员映射、员工信息和内部字体域名仍需公司发布授权。
推荐使用公司批准的私有仓库，未经许可不要公开代码或截图。

## 环境与安装
本整理包按原启动器的Python 3.10+分支提供依赖，建议在独立虚拟环境运行。
依赖约束取自源码，不是经过完整安装测试的锁定环境。

```bash
python -m venv .venv
# Windows PowerShell
.venv\Scripts\Activate.ps1
# macOS/Linux：source .venv/bin/activate
python -m pip install -r requirements.txt
```

## 本地连接配置
将配置模板复制为同目录的local_config.json，在本地填入授权连接信息：

Windows PowerShell：
```powershell
Copy-Item local_config.json.example local_config.json
```

macOS/Linux：
```bash
cp local_config.json.example local_config.json
```

也可设置环境变量TRIP_DB_DSN、TRIP_DB_USER、TRIP_DB_PASSWORD；环境变量优先于JSON，包括显式空值。本工具不读取.env。
JSON必须为UTF-8对象，路径相对于主程序；真实JSON已列入.gitignore，但仍须审查提交内容。
无页面账号/密码输入框，修改配置后需重启工具；数据库子进程会读取同一配置。

## 启动
```bash
python trip_monitor_v29.py
```
启动器使用当前Python环境检查/自动安装必要依赖，随机选择本机端口，启动Streamlit并打开浏览器。请保持终端开启；Ctrl+C停止服务。
不同于WMS跌单工具，此启动器不自动创建独立虚拟环境。双击启动取决于本机Python文件关联。

手动Streamlit启动必须设置TRIP_MONITOR_CHILD=1：

```powershell
# Windows PowerShell
$env:TRIP_MONITOR_CHILD="1"
python -m streamlit run trip_monitor_v29.py --server.address=127.0.0.1 --browser.gatherUsageStats=false
```

```bash
# macOS/Linux
TRIP_MONITOR_CHILD=1 python -m streamlit run trip_monitor_v29.py --server.address=127.0.0.1 --browser.gatherUsageStats=false
```

可选环境变量ORACLE_CLIENT_LIB_DIR提供Instant Client目录初始值；兼容性由DBA核对。

## 使用概要
Trip页默认订单日期为电脑今天至明天，路线%1314%，时间修正+8小时。须根据实际业务及数据库时区确认。
未锁定时每180秒刷新；首次成功快照后可锁定暂停查库。锁定期间仍可筛选和记录跟进。
包裹查询页仅非空提交/历史重新查询时查库，不自动刷新；CSV包含全部查询结果，分页仅影响显示。

## 导出与边界
Trip页面可下载完整SQL和诊断日志；包裹页可下载全部结果CSV、实际SQL/绑定值报告及错误日志。
当前代码没有Trip结果Excel导出，不应将其描述为已有功能。
跟进标记和输入历史只在当前网页会话保留，不跨用户共享、不持久化、不回写WMS、不自动发送通知。
GitHub上传只托管源码，并不运行Oracle/Streamlit后端。

## 文档与验证
参见docs下的口径、运维、上传及安全文档。
本次完成静态语法、原连接信息移除及核心纯函数样例检查；未连接Oracle或验收完整UI、依赖安装和下载。
未擅自添加开源许可证，由代码权利人决定发布范围和许可。

## 工具预览

- Trip监控、跟进页面
  
![Trip现场监控首页](./工具概览/Trip现场监控首页.png)
![Trip现场监控跟进页面](./工具概览/Trip现场监控跟进页面.png)

- Trip生命周期统计页面

![已关Trip生命周期统计](./工具概览/已关Trip生命周期统计.png)

- 包裹详细信息批量查询界面

![包裹查询界面1](./工具概览/包裹查询界面1.png)
![包裹查询界面2](./工具概览/包裹查询界面2.png)
