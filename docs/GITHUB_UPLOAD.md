# GitHub上传说明

## 发布前
优先建立公司批准的私有空仓库，确认业务SQL、内部资源及代码托管授权。原脚本不要上传。
解压本包，上传项目源码和文档，不是仅上传ZIP。真实配置留在本机且不得Git跟踪。

## Git步骤
在包含README.md的解压目录运行：

```bash
git init
git add .
git diff --cached --stat
git diff --cached
# 逐项审查连接信息、业务数据与截图后再继续
git commit -m "Initial Trip monitor v29 project"
git branch -M main
git remote add origin <YOUR_REPOSITORY_URL>
git push -u origin main
```

替换仓库地址并按账号/公司规则认证。也可网页上传解压内容；保留.gitignore和配置模板，真实local_config.json不能上传。
GitHub仓库托管不等于运行部署；需要本地Python、依赖、数据库和网络权限。
若秘密已进入历史，先轮换并按GitHub官方指引清理；本包不改动任何现有远程仓库。

## 建议提交清单
- 主程序、requirements、README、配置模板、.gitignore。
- docs业务口径、运维、安全与上传说明。
- CHANGELOG记录本次连接配置改动。
- 不提交真实配置、原始脚本、CSV、诊断报告、临时pickle及业务截图。

本次未自动添加许可证、生产部署、GitHub Actions或自动运行数据库的工作流，避免未经授权扩展发布范围。
