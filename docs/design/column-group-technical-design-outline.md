# Lance Column Group 技术设计总大纲

> 定位：架构总览、模块边界、当前能力、近期机会与持续优化状态的统一入口
> 分支：`main`（统一开发分支）
> 状态：P0–P3 及收尾硬化已完成；具备受控试点条件，生产化与上游对齐进行中
> **摘要**：把 Lance 的列从“全表共享的物理文件集合”提升为“可按业务标签代独立分组、独立放置、独立建索引、独立生命周期管理的单元”。当前分支已完成业务分组、多 base、组内索引共置、GC 和兼容性硬化；root 仍是全局目录与提交点。
>
> 阶段划分：P0 = column-group 基础与正确性；P1 = 业务分组；P2 = 生命周期与多 base；P3 = 索引共置与硬化。
>
> 维护规则：本大纲为持续维护的总纲，不绑定日期和固定 HEAD；功能状态、近期机会和模块优化目标随代码与验证结果更新，代码实况以分支最新提交为准。
>
> 关联材料：进展记录、业务分组详细设计、Benchmark 记录和 PR 描述由内部工作区维护；本文件是仓库内的总大纲快照。

## 1. 文档目的

本文回答以下问题：

1. 为什么做 column group，业务背景是什么；
2. 整体架构目标和非目标；
3. 这个改动影响哪些功能模块；
4. 重点改造的是哪几件事；
5. 当前代码分支已经完成了什么、还缺什么；
6. 近期最值得投入的优化机会是什么；
7. 每个模块优化后应达到什么状态，以及如何验证。

本文不展开具体函数、参数和代码路径，重点放在**功能语义、模块边界、当前状态与演进目标**。详细设计、实现记录和 benchmark 通过关联文档维护，本大纲负责统一状态口径和近远期路线。

---

## 2. 背景

### 2.1 业务场景

自动驾驶标注服务可以用一张超宽表表示：

- **行**：资产 ID；
- **列**：标签；
- **值**：标签状态（0 无、1 红、2 黄……）。

业务特点：

- 标签持续增长，规模到上万列；
- 标签的历史版本也作为新列保留；
- 每次模型/规则刷新会**批量追加一批新标签**；
- 标签数据需要按代/版本做生命周期管理；
- 底层可能使用多个对象存储桶（不同 OSS），希望新标签与旧标签在物理上隔离。

### 2.2 真正的痛点

不是单纯的元数据 IO，而是：

> **新写入的一批标签，不能扰动存量标签的读取；同时要能按标签代做管理。**

具体表现：

- 新标签需要新的物理桶/文件，与旧标签隔离；
- 但对外仍是同一张逻辑表；
- 旧标签查询不应因为新标签写入而变慢、读更多文件或加载新索引；
- 标签代需要能列出、迁移、退役、删除。

### 2.3 为什么需要 column group

Lance 原有的 manifest 以“全表 + 全列文件列表”为中心：

- 宽表下 root manifest 随列数增长；
- 新列写入可能落入旧文件/旧组；
- 列的生命周期没有物理边界；
- 索引和数据默认都在主存储，难以按业务代隔离。

Column group 把“一组列”变成**可独立定位、独立提交、独立放置、独立维护**的物理单元，为上述业务语义提供基础。

---

## 3. 目标与非目标

### 3.1 目标

1. **业务定义分组**：由业务声明“这批列属于哪个标签桶”，而不是 writer 按宽度猜。
2. **写入隔离**：新代标签默认创建新组；只有明确追加时才动目标组；旧组不被自动填满。
3. **存储隔离**：一个组的数据、组元数据、索引元数据和索引文件可以放在同一个注册存储位置。
4. **生命周期**：按组列出、命名、迁移、删除；时间旅行仍可回溯。
5. **维护边界**：compaction/repack/cleanup 尊重组边界，不跨组破坏隔离。
6. **兼容演进**：旧表、旧 reader、全局索引、非分组表不被静默破坏。

### 3.2 非目标（当前阶段）

- 不做跨组全局索引的物理下沉；全局索引仍留在 root。
- 不做完全去中心化的元数据服务；root 仍是全局目录和提交点。
- 不做 root 的完全 sublinear 化（bucket directory 仍属后续）。
- 不做多组同一次写入（当前一次写入一个组）。
- 不承诺所有索引类型都直接写目标 base；vector 仍有 fallback。
- 不做生产级多租户/权限模型改造。

### 3.3 验收原则

- **隔离优先于元数据 IO**：先保证旧组 0 改动，再谈打开成本。
- **物理可验证**：不只看 manifest 字段，要看到文件真的落在目标存储。
- **真实环境验证**：本地多 base + 真实 Aliyun OSS 双验证。
- **旧路径不回归**：普通表、匿名组、root 全局索引保持可用。

---

## 4. 架构总览

### 4.1 逻辑模型

```text
一张逻辑表
  ├── 组 A（业务标签族 "traffic_light"，版本 v1）
  │     ├── 字段：tl_red / tl_yellow / tl_green
  │     ├── 数据文件
  │     ├── 组 manifest（字段、fragment 文件、可选索引元数据）
  │     └── 索引文件（可选）
  ├── 组 B（"weather"，版本 v1）
  └── 匿名组（按宽度生成的历史组）
```

- 组是**顶层字段的集合**；嵌套字段归到顶层 owner；
- 一个组可以有一个或多个数据文件（追加会产生多个）；
- 组对象不可变，内容寻址；append 生成新对象，旧对象留给旧版本；
- 组可以由业务命名，也可以是历史匿名组。

### 4.2 物理布局

```text
dataset root（权威）
  _versions/                 版本 manifest / 事务日志
  _column_manifests/...      root 上的组对象（未下沉的组）
  root manifest:
    base_paths = { 1: oss://bucket-a, 2: oss://bucket-b }
    group refs / global indices

data-only base 1（严格共置时）
  _column_manifests/...      组 manifest（含该组的索引元数据）
  <uuid>/...                 索引文件
  xxx.lance                  数据文件

data-only base 2
  ...
```

关键点：

- **主元信息只在 root**；data-only base 不保存“自己的表 manifest”；
- root 的 `base_paths` 告诉 reader 每个 base 对应哪个对象存储；
- 数据文件、组 manifest、索引文件通过 `base_id` 归属到具体 base；
- 全局索引仍留 root；组内索引随组走。

### 4.3 元数据权威与版本

- 打开表只读 root 的最新 manifest；
- root manifest 记录组引用（组 id、字段、base、组对象路径、大小）；
- 组 manifest 记录该组的 fragment 文件、字段定义（按需）、组内索引元数据；
- 每次提交是 root 上的一次原子版本切换；
- 时间旅行/回滚以 root 版本为准；
- 迁移组只改变新版本的引用，旧版本仍指向旧位置，所以旧文件要等旧版本过期 + GC 才删除。

### 4.4 读写流程（功能视角）

**写入**

1. 业务声明本批列、组标识（族 + 版本）、写入模式（新建/追加/确保）、目标存储；
2. 校验组归属、模式、列覆盖、存储是否匹配；
3. 新字段写入组标识 metadata；
4. 回填按“组 × fragment”写文件，旧组不重写；
5. 提交时创建/更新目标组对象，其他组对象复用；
6. root 原子提交，版本前进。

**读取**

1. 读 root manifest 和 base 映射；
2. 按投影字段选择组；
3. 从组所在 base 加载组 manifest；
4. 同时拿到组内索引元数据；
5. 数据/索引文件按 base 解析；
6. 合并 root 全局索引和组内索引后做查询规划。

**维护**

- compaction/repack 以组为边界写文件；
- 组内索引随组保留/重映射；
- cleanup 按 retained 版本回收 base 上的索引目录和旧组 manifest；
- 生命周期操作以组为单位，不触碰其他组。

---

## 5. 影响模块（功能域）

| 功能域 | 影响程度 | 主要影响 |
|---|---|---|
| 元数据与格式 | 高 | root/组 manifest、字段 metadata、组身份、组内索引、兼容标志 |
| 写入与 schema evolution | 高 | 新列归组、默认不填旧组、每组每 fragment 一个文件、提交拆分 |
| 读取与投影 | 高 | 按组加载、lazy/projection、组 base 解析、索引合并 |
| 索引 | 高 | 索引文件放置、组内索引元数据、查询发现、drop/GC、compaction 保留 |
| 多存储 / base | 高 | base 注册、数据/组/索引放置、迁移、root 引用 |
| 生命周期 | 中高 | 列出/命名/删除/迁移组，时间旅行语义 |
| 维护 | 高 | compaction/repack 组边界、索引 remap、cleanup |
| 兼容与绑定 | 中 | 旧表匿名组、旧 reader 行为、Python 绑定 |
| 测试与可观测 | 中 | 多 base/OSS 验证、隔离指标、回归基线 |

各模块的当前完成度、下一步优化和优化后目标统一记录在 §10“模块优化状态台账”。

### 5.1 元数据与格式

- 组引用增加 base 归属；
- 组 manifest 增加组内索引元数据；
- 字段 metadata 持久化组标识；
- 新增 group-index 兼容标志；
- 旧的匿名组和 root 索引继续可读。

### 5.2 写入与 schema evolution

- 写请求从“只给列”扩展为“列 + 组声明 + 模式 + 目标存储”；
- 新列默认新组，不再按宽度自动填旧组；
- 同组多列写同一个文件；
- 组对象/root 引用的提交是原子的；
- 旧组对象和旧数据文件不被重写。

### 5.3 读取与投影

- 全量、投影、lazy 三种读取都要能按组选择；
- 组对象可能在不同 base，读取要按 base 解析；
- 组内索引元数据要参与查询规划；
- root 全局索引仍要合并进来。

### 5.4 索引

- 索引文件可以写到目标 base；
- 索引元数据可以从 root 下沉到组 manifest；
- 查询能发现组内索引；
- 数据搬迁/compaction 后索引仍有效；
- drop/cleanup 能回收组索引文件；
- 旧 reader 需要明确拒绝不理解的布局。

### 5.5 多存储

- base 注册和解析；
- 数据、组 manifest、索引文件可以同 base；
- 存量组可以迁移；
- 旧版本仍指向旧 base；
- dataset-root base（shallow clone/branch source）不能被误清理。

### 5.6 生命周期与维护

- 按组 list/name/drop/move；
- drop 只影响目标组；
- 时间旅行保留旧版本；
- compaction/repack 不跨组；
- cleanup 按 retained 版本回收。

### 5.7 兼容与绑定

- 旧表没有组名，继续按匿名组读；
- 旧 reader 遇到新布局要拒绝，而不是静默漏索引；
- Python 绑定提供最小能力；
- 功能仍标记为 unstable，未承诺正式格式。

---

## 6. 重点改造内容

### 6.1 分组模型：从“宽度推导”到“业务声明”

**改造前**：writer 按列宽/组宽把新列塞进有空位的组。

**改造后**：

- 组有业务标识（族 + 版本）；
- 写请求声明本批列属于哪个组；
- 模式明确区分“新建一代 / 追加到已有组 / 确保存在”；
- 组标识写入字段 metadata，rename/drop 自动跟随；
- 默认行为是“新组”，不再自动填旧组；
- 业务身份使用“族 + 版本”，不依赖内部最小字段 id；内部 id 只用于排序/定位。

**价值**：业务能控制刷新批次的物理边界，而不是靠列数碰运气。

### 6.2 写入隔离：新代与旧代分离

- 新代默认新组、新文件；
- 追加模式只更新目标组对象，其他组对象复用；
- 每组每 fragment 一个文件，避免一个文件跨组；
- 提交时 old group 0 改动；
- 存量数据文件不重写，只改引用。

**价值**：新标签写入不会触发旧标签的数据/元数据重写。

### 6.3 存储放置：数据、组元数据、索引共置

- 表维护 base 注册表；
- 新组的数据文件可以写到指定 base；
- 组 manifest 跟随组数据落到同一 base；
- 组内索引元数据和索引文件也落到同一 base；
- root 只保留组引用和全局索引；
- 存量组可以迁移到新 base，旧版本保留旧位置。

**价值**：一个标签代在物理上是一个完整单元，桶之间只共享很小的 root 目录。

### 6.4 索引共置：索引不再是全局共享 payload

- 索引文件支持写到目标 base；
- 当索引字段和文件都属于某个有 base 的组时，索引元数据从 root 下沉到组 manifest；
- 查询时合并“root 全局索引 + 组内索引”；
- 数据 move/append/compaction 后组内索引仍保留；
- drop 组/索引时能移除对应元数据；
- 新增兼容标志，旧 reader 不会静默漏索引；
- 标量索引支持直接写目标 base，vector 暂保留“先构建后复制”。

**价值**：新标签的索引构建/读取不再和旧标签共享 root 索引 payload。

### 6.5 生命周期与维护边界

- 按组列出、命名、迁移、删除；
- drop 只删目标组，其他组不动；
- 迁移只改新版本引用，旧版本可回溯；
- compaction/repack 以组为边界；
- cleanup 按 retained 版本回收 base 上的索引目录和旧组 manifest；
- 跳过 dataset-root base，避免误删别的 dataset。

**价值**：标签代可以独立运维，不会被全表维护操作“顺带”影响。

### 6.6 兼容与降级

- 旧表保持匿名组读取；
- 新布局通过 feature flag 表达；
- 旧 reader 对不理解的 group-index 布局拒绝，而不是返回不完整结果；
- 显式分组写失败时返回错误，不静默退化为 root；
- 全局索引保持 root，不强行下沉；
- 普通表/非分组表继续走原路径。

---

## 7. 当前分支已实现

### 7.1 基础能力

- column-group manifest 的 root/组对象读写；
- 建表、append、compaction 按组写文件（C 路径）；
- 全量/投影/lazy 读取；
- schema 分片（受 flag 控制）；
- 嵌套列、blob 留在 root；
- 默认组宽推导；
- 256 文件/片段上限与错误信息；
- 空表首写、超限布局等正确性修复。

### 7.2 业务能力（P1–P3）

| 能力 | 状态 | 功能说明 |
|---|---|---|
| 业务分组 | ✅ | 组标识、新建/追加/确保、字段 metadata、默认不填旧组 |
| 生命周期 | ✅ | 列出、命名、删除组；迁移和旧版本回溯已覆盖 |
| 多 base 数据放置 | ✅ | 组数据可写不同 base；组 manifest 与可共置索引随组落到同一 base |
| 多组同批写入 | ✅ | 单次事务可按多个 `ColumnGroupSpec` 创建/追加多个组，每组可选择自己的 base |
| 存量迁移 | ✅ | 复制组数据到目标 base，旧版本保留 |
| 索引文件落 base | ✅ | 标量和 Vector 索引统一直接写目标 base；已用 BTree/Bitmap/IVF_FLAT 回归 |
| 组内索引元数据 | ✅ | 组 manifest 持有索引元数据，组 manifest 落组 base；root 只保留 global indices |
| 组索引查询 | ✅ | root/global + 组内索引合并，query/describe 可见 |
| 全局索引兼容 | ✅ | 全局索引继续留 root，与组索引共存 |
| 索引 drop/GC | ✅ | 删除组索引元数据；cleanup 回收 data-only base 上未引用索引目录 |
| 组 manifest GC | ✅ | cleanup 回收 data-only base 上旧组 manifest |
| 兼容标志 | ✅ | 旧 reader 对 group-index 布局拒绝，避免静默漏索引 |
| 存储不匹配校验 | ✅ | 有 base 的命名组要求索引 target base 与 group base 一致 |
| 索引继承提示 | ✅ | ref 级 `has_indices` 让 commit 跳过不可能拥有索引的组 manifest |
| Group manifest 元数据缓存 | ✅ | 已打开 Dataset 的不可变 group manifest 从 metadata cache 复用；热缓存下 commit 和索引加载不再重新读取 indexed group 对象 |
| 跨 base compaction | ✅ | 组感知 writer 按持久化 group 选择各自 base；compaction 后 data file、group manifest 和 group-owned index 仍留在原 base |

> 上表“✅”表示当前设计范围内功能已落地，不等同于生产就绪、正式格式或所有规模化场景已验证。

### 7.3 关键行为

- 新代写入：旧组对象/文件 0 改动；
- 追加写入：只更新目标组；
- 同组多列：同 fragment 一个文件；
- 多组同批：一个事务原子提交，每组每 fragment 一个文件，可分别落不同 base；
- Vector 索引：直接写目标 base，root 不再保留 staging 副本；
- Group index 继承：热缓存下复用内存中的旧 group manifest，索引加载同样优先走缓存；
- 跨 base compaction：每组输出文件写回该组原 base，不把其他组拖回 root；
- 组数据/组 manifest/可共置索引同 base；
- 迁移后旧版本仍可读；
- drop 组/索引只影响目标；
- cleanup 只回收未引用对象。

### 7.4 验证情况（阶段性快照）

- 单元/集成：`dataset_column_groups` **65 passed / 3 ignored**；
- `lance` lib：**11,191 passed / 12 ignored**；
- `lance-table`：**1,691 passed**；
- clippy `-D warnings`、fmt clean；
- 本轮新增覆盖：
  - 单事务创建两个业务组，分别落两个 `file://` base；
  - 同组每 fragment 一个文件，旧组 ref 与对象保持不变；
  - Vector IVF_FLAT 索引直接写 group base，root 无 staging；
  - ref 级索引提示跳过无索引 group manifest 读取；
  - group-owned vector index reopen 后可被完整发现；
  - 删除所有 group manifest 后，热缓存仍可完成索引加载和下一次 commit；
  - 两个业务组分别位于两个 base，compaction 后两组 ref、data files 和 group-owned BTree indices 仍留在各自 base。
- 历史真实 Aliyun OSS 功能烟测（上一阶段快照，临时 bucket 测后删除）：
  - 组数据/组 manifest/索引元数据/索引文件同桶；
  - BTree + Bitmap 直接写目标 base；
  - 查询、compaction、move、drop；
  - 索引目录和旧组 manifest 的 cleanup。

> 每次完成关键回归后更新本节快照；具体场景、失败项和原始数据在进展/benchmark 记录中留存。

### 7.5 分支与交付状态

- 开发分支：`main`（统一开发分支，不再新增临时开发分支）
- 当前阶段提交：`dfe77483e`（多组/Vector）、`e06ac5d91`（group manifest 热缓存）、`321ff4d9f`（跨 base compaction）；
- 代码和大纲文档统一提交到 `main` 后推送 `origin/main`；
- PR/MR 尚未创建；当前阶段不创建，待功能真正完成后统一处理；
- 具体提交、tag 和逐次验证结果由 git 历史与关联进展文档维护，本大纲不绑定固定 HEAD；
- §7.4 的测试数字是阶段性验证快照，后续回归结果应覆盖更新，不能视为永久基线。

---

## 8. 当前限制与风险

### 8.1 功能与工程限制

1. **Repack 单独验证**：跨 base compaction 已覆盖，但独立 repack 路径和更复杂的索引 remap 场景仍需专项验证。
2. **Root 仍是全局目录**：root 仍为 O(总列数/组数)，新增组仍会扩大 root metadata；数据/索引的物理隔离已经成立，但完整的元数据与性能隔离尚未完成。
3. **组对象 O(F) 分段**：组 manifest 每次 append 重写，fragment 很多时成本高。
4. **索引元数据继承成本**：ref 级提示和 group manifest 缓存已消除热缓存路径的重复读取；冷缓存下拥有索引的组仍需逐个加载，成本为 O(indexed groups)。
5. **生命周期封装不完整**：已有 list/name/drop/move 和版本回溯，但没有独立的软退役/恢复 API。
6. **dataset-root base 清理跳过**：由所属 dataset 处理，需明确所有权和运维边界。
7. **Python 运行时测试**：目前只做了编译检查，未跑完整运行时用例；Java 绑定尚未落地。
8. **规模化 benchmark 不足**：10k/65k 宽表在“多索引 + 多 base + 高频提交”组合下仍缺完整矩阵。
9. **社区对齐/正式格式**：仍标记为 unstable，未与上游 #10509 最终形态对齐。

### 8.2 主要风险

- root 仍是全局提交点；高频提交或大量组时可能成为瓶颈；
- 物理数据隔离不等于完整性能隔离，老标签查询仍可能承担增长的 root 元数据成本；
- 旧 reader 兼容依赖 feature flag，格式仍在演进；
- 跨 base compaction/repack 的索引 remap 还需更多场景验证；
- 多 base 的权限、凭据、配额和故障恢复尚未产品化；
- 宽表在“多索引 + 多 base + 高频提交”组合下的规模化 benchmark 不完整；
- 仍为 unstable 格式，对外承诺前需完成上游和正式 spec 对齐。

### 8.3 阶段判断

- **功能原型/工程验证：已闭环。** 核心业务语义、读写主链路、索引共置、GC 和 OSS 功能验证均已完成。
- **受控试点：具备条件。** 已支持同批多组和 Vector direct；仍需监控 root metadata 增长、组对象 O(F) 和 indexed-group 继承成本。
- **生产/GA：尚未满足。** 需要补齐规模化 benchmark、完整绑定、运维能力、故障验证和正式格式收口。

---

## 9. 近期机会与优先级

本节记录近期最值得投入的优化机会。机会完成后，应同步更新 §10 对应模块的“当前状态/证据”，并把优化后状态纳入后续回归基线。

| 优先级 | 近期机会 | 状态 | 当前瓶颈 | 优化后状态 | 验收/观测口径 |
|---|---|---|---|---|---|
| P0 | Root bucket directory / 组引用目录化 | ☐ 待开始 | root 仍为 O(总列数/组数)，新增组会扩大元数据读取 | root 只保留小型目录和必要 ref；新增组不显著改变老标签查询的元数据读取量 | 新增 N 组后老标签投影 bytes/GET 波动可控；root 大小有界 |
| P0 | Group index 继承 O(groups) 优化 | ✅ 热缓存路径完成 | 无索引组已跳过；已打开 Dataset 的 indexed group 从 metadata cache 复用，冷缓存仍按 indexed groups fallback | 通过缓存或增量引用降低 commit 元数据读取 | 删除 group manifest 对象后，热缓存仍能完成索引加载和 commit；冷路径保持正确 fallback |
| P1 | 组 manifest O(F) 分段 | ☐ 待开始 | 每次 append 重写整个 O(F) 组对象 | 组 manifest 分段，append 只写增量段 | F=1k/10k 时 append 字节和提交延迟明显下降 |
| P1 | 多组同批写入 | ✅ 已完成 | 已支持单次调用多个业务组 | 单次事务按业务声明创建/追加多个组，旧组仍 0 改动，每组可独立选 base | 多组原子提交、隔离性、错误回滚和 reopen 测试 |
| P1 | Repack 与跨 base 维护加固 | ◐ 跨 base compaction 已完成 | 独立 repack 场景及复杂跨 base remap 尚未专项覆盖 | 独立 repack 场景可用，跨 base compaction/repack 正确 remap 索引 | 新老版本均可读，查询结果一致，GC 不误删 |
| P1 | Vector 索引 direct write | ✅ 已完成 | 所有索引类型已统一走目标 base | 满足条件时所有索引类型直接写目标 base | root 无 staging 残留，base 内数据/索引/元数据完整 |
| P2 | Python 运行时与 Java 绑定 | ◐ Python 最小绑定 | Python 仅最小绑定和编译检查，Java 未做 | 完整 group 读写、生命周期和索引控制面绑定 | 跨语言 roundtrip、错误语义和兼容性测试 |
| P2 | 规模化 benchmark 矩阵 | ☐ 待开始 | 10k/65k 宽表的多 base + 多索引组合数据不足 | 可复现的 GET/延迟/吞吐/成本矩阵和回归阈值 | benchmark 结果可重复，并纳入发布验收 |
| P2 | 运维与故障硬化 | ☐ 待开始 | 权限、配额、凭据、失败恢复和监控不足 | 具备多租户边界、可观测指标和故障恢复手册 | 故障注入、长稳、清理审计和权限隔离测试 |
| P2 | 正式格式与上游对齐 | ☐ 待开始 | 本地 feature flag 分配，格式 unstable | 稳定 spec、兼容策略和上游评审结论 | 上游接受或明确演进路径，旧 reader 行为有测试 |

---

## 10. 模块优化状态台账

本节是各模块“当前状态 → 优化后状态”的统一台账。每次优化落地后更新对应行的状态、证据和下一步，不新建平行状态表。

状态口径：

- ✅ **当前范围完成**：设计范围内功能已落地，并有回归或环境验证；
- ◐ **已落地待硬化**：主功能可用，但规模、边界、生产化或完整验证仍待补齐；
- ☐ **待启动**：尚未进入实现。

| 模块 | 当前状态 | 已落地 | 下一步优化 | 优化后目标状态 | 验证/证据 |
|---|---|---|---|---|---|
| 元数据与格式 | ◐ | root + 组 manifest、字段 metadata、schema 分片、group-index flag、ref 级索引提示、group manifest metadata cache | root bucket directory、组 manifest O(F) 分段 | root 有界，组对象按增量维护，新增组对老标签元数据读取影响可控 | root 大小/GET/commit bytes；多版本 reopen/restore |
| 写入与 schema evolution | ✅ 当前范围 | 业务组 spec、New/Append/Ensure、多组同批写入、每组每 fragment 一个文件、旧组不重写 | 必要的列级幂等/Replace 语义 | 一次事务可表达多组批量追加，保持原子性与隔离性 | 多组隔离、旧组 0 改动、失败回滚、同组单文件断言 |
| 读取与投影 | ✅ 当前范围 | 全量/投影/lazy、按组选择、base 解析、root/group 索引合并 | 降低 root 全局目录对投影 open 的影响 | 投影只支付命中组和必要 root 引用成本 | 老标签投影 bytes/GET 随新增组数保持稳定 |
| 索引 | ◐ | 标量 + Vector index direct base、group manifest 持有索引、热缓存继承、query/describe、drop/GC、兼容 flag | 冷缓存 indexed-group 继承优化；跨 base remap 硬化 | 所有可共置索引同 base，查询/维护发现完整，commit 成本可控 | root 无 staging；move/compaction/repack/drop 后查询一致；GC 审计 |
| 多存储 / base | ◐ | base 注册、数据/组 manifest/标量索引落 base、存量迁移、旧版本保留 | 权限/凭据/配额、dataset-root base 所有权、跨 base 运维 | 多桶放置可运营、可审计、可恢复 | 真实 OSS 多桶、权限隔离、失败恢复、清理审计 |
| 生命周期 | ✅ 当前范围 | list/name/drop/move、drop 不影响其他组、时间旅行回溯 | 软退役/恢复 API 与按组生命周期运维封装 | 标签代可独立退役、恢复、迁移和删除，且版本语义清晰 | 生命周期状态机、旧版本读取、误删保护测试 |
| 维护 / GC | ◐ | compaction 按组并保持各组的 base、group index 保留、索引 UUID 和旧 group manifest 回收 | 独立 repack 验证、复杂跨 base remap、并发提交与清理安全 | 维护操作不破坏组边界、索引有效性和未引用对象回收 | compaction/repack 回归、GC dry-run/审计、旧版本可回溯 |
| 兼容与绑定 | ◐ | 旧表匿名组、全局索引兼容、旧 reader flag 拒绝、Python 最小绑定 | Python 运行时全覆盖、Java 绑定、正式兼容矩阵 | 多语言可用，旧 reader 行为明确且可测试 | 跨语言 e2e、旧版本 reader 测试、feature flag 组合矩阵 |
| 测试与可观测 | ◐ | 本地全量回归、group 集成测试、真实 OSS 功能烟测 | 规模化 benchmark、故障注入、长期稳定性和隔离指标 | 每次发布有可复现性能与正确性基线 | GET/延迟/吞吐/成本、root 增长、错误率和长稳报告 |
| 社区与格式 | ☐ | unstable 标志和本地 flag 分配 | 正式 spec、上游 #10509 对齐、兼容/演进策略 | 格式可对外承诺，能进入上游评审和生态实现 | spec review、上游测试、跨版本兼容验证 |

---

## 11. 演进路线

| 阶段 | 重点 | 退出标准 |
|---|---|---|
| 当前 | 业务分组、生命周期、多 base、索引共置、GC、多组同批、Vector direct、ref 级索引提示、group manifest 热缓存、跨 base compaction 已完成 | 当前设计范围内回归绿，关键路径有本地和 OSS 功能验证 |
| 近期 | root bucket directory、索引继承成本、组 manifest O(F)、repack/跨 base 硬化 | 老标签查询对新增组不敏感，维护路径和提交成本有可复现数据 |
| 中期 | 规模化 benchmark、完整绑定、运维与故障硬化 | 宽表多 base 多索引场景可稳定运行，控制面跨语言可用 |
| 产品化 | 正式格式、上游对齐、权限/配额、监控与发布体系 | 格式和兼容策略明确，具备生产 SLA、运维和回滚能力 |

---

## 12. 术语

- **组（group）**：一组顶层字段的物理单元。
- **组标识（group key）**：业务名 + 版本/代。
- **组 manifest**：描述该组字段、fragment 文件、组内索引的不可变对象。
- **base**：注册到表上的对象存储位置；data-only base 不保存表 manifest。
- **root**：dataset 根，保存版本、组引用、全局索引和 base 映射。
- **匿名组**：没有业务名、按宽度生成的历史组。
- **全局索引**：不属于任何单个组、仍留在 root 的索引。
- **严格共置**：数据、组 manifest、索引元数据、索引文件都在同一个 base。

---

## 附录：相关文档

以下文档为历史快照；文件名已去除日期，内容保留原始实现阶段和验证信息。状态以本大纲和分支最新验证为准。

- 进展记录（历史快照，内部维护）
- 业务分组详细设计（历史快照，内部维护）
- Benchmark 记录（历史快照，内部维护）
- PR 描述（内部维护）
