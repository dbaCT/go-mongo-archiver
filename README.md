# go-mongo-archiver

`Golang` 实现的 MongoDB 数据归档工具，提供两种工作模式：

- **archive**：按查询条件，从源端读出数据，写入目标（本地文件或 MongoDB 数据库）
- **clean**：按查询条件，从源端删除无用数据（无目标端，仅清理）。

## 编译

```
git clone https://github.com/dbaCT/go-mongo-archiver.git
cd go-mongo-archiver/cmd/archiver/
go build -o go-mongo-archiver
```

## 限制和建议

- 归档对象必须有 `ObjectID` 类型的 `_id` 列
- 为 `--srcQuery` 的过滤条件建立合适的索引


## 使用示例

### 1. 归档到本地文件

```bash
./go-mongo-archiver \
  --srcHosts "10.0.0.1:27017,10.0.0.2:27017,10.0.0.3:27017" \
  --srcUsername archiver --srcPassword '******' \
  --srcDatabase dbName --srcCollection colName \
  --srcQuery '{"createTime":{"$lt":{"$date":"2026-01-01T00:00:00.000Z"}}}' \
  --tgtType file --tgtPath /data/archive --tgtFormat bson \
  --srcDelete
```

### 2. 归档到另一个 MongoDB 集群（不删源数据）

```bash
./go-mongo-archiver \
  --srcHosts "10.0.0.1:27017,10.0.0.2:27017,10.0.0.3:27017" \
  --srcUsername archiver --srcPassword '******' \
  --srcDatabase dbName --srcCollection colName \
  --srcQuery '{"createTime":{"$lt":{"$date":"2026-01-01T00:00:00.000Z"}}}' \
  --tgtType mongo \
  --tgtHosts "10.0.0.4:27017,10.0.0.5:27017,10.0.0.6:27017" \
  --tgtUsername archiver --tgtPassword '******' \
  --tgtDatabase dbName --tgtCollection colName \
  --tgtWriteMode upsert
```

### 3. 清理数据

```bash
./go-mongo-archiver \
  --workMode clean \
  --srcHosts "10.0.0.1:27017" --srcUsername cleaner --srcPassword '******' \
  --srcDatabase logs --srcCollection events \
  --srcQuery '{"status":"expired"}' \
  --srcLimit 1000 --sleep 200ms
```

## 参数说明

### 运行控制

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--workMode` | `archive` | `archive` 或 `clean` |
| `--sleep` | `100ms` | 每批操作之间的间隔时长 |
| `--progress` | `5s` | 运行日志的输出间隔时长 |
| `--logFile` | `stdout` | 日志文件|

### 源端

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--srcHosts` |  | 逗号分隔的 `host:port` 列表 |
| `--srcUsername` |  | 源端账号|
| `--srcPassword` |         | 源端密码           |
| `--srcAuthDB` | `admin` | 认证库 |
| `--srcDatabase` |  | 源端库名 |
| `--srcCollection` |  | 源端集合名 |
| `--srcQuery` | `{}` | 查询条件（`Extended JSON` 字符串）|
| `--srcLimit` | `500` | 每批处理的文档数（>0） |
| `--srcDelete` | `false` | 是否删除源集合中的文档，仅 `archive` 模式有效 |

### 目标端（仅 archive 模式）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--tgtType` | `file` | `file` 或 `mongo` |
| `--tgtPath` | `.` | file 模式：输出根目录 |
| `--tgtFormat` | `bson` | file 模式：`bson` 或 `json`|
| `--tgtHosts` |  | mongo 模式：参考源端对应参数 |
| `--tgtUsername` |  | mongo 模式：参考源端对应参数 |
| `--tgtPassword` |  | mongo 模式：参考源端对应参数 |
| `--tgtAuthDB` | `admin` | mongo 模式：参考源端对应参数 |
| `--tgtDatabase` |  | mongo 模式：参考源端对应参数 |
| `--tgtCollection` |  | mongo 模式：参考源端对应参数 |
| `--tgtWriteMode` | `insert` | mongo 模式：写入策略，见下表 |

**tgtWriteMode：**

| 值 | 行为 |
| --- | --- |
| `insert` | 目标端直接插入，`_id` 冲突就退出 |
| `upsert` | 目标端按 `_id` 判断，冲突则覆盖插入 |
| `ignore` | 目标端按 `_id` 判断，冲突则跳过 |
